import hashlib
from dataclasses import dataclass
from itertools import batched
from typing import Iterable, Tuple

from models import (
    PolicyEvaluatorGrantDbo,
    PolicyEvaluatorResultDbo,
    PolicyEvaluatorSnapshotDbo,
    PolicyEvaluatorStateDbo,
)
from pyroaring import BitMap
from sqlalchemy import (
    Column,
    Integer,
    MetaData,
    String,
    Table,
    delete,
    insert,
    literal,
    select,
    text,
)
from sqlalchemy.engine import Connection
from sqlalchemy.orm import defer

SNAPSHOT_FORMAT_VERSION: int = 1
COMMITTED: str = "committed"
EXPIRED: str = "expired"
LOAD_BATCH_SIZE: int = 10_000
STREAM_BATCH_SIZE: int = 50_000

_staging_metadata = MetaData()
# primary keys index the temp tables inline on both dialects: on MySQL, CREATE INDEX or
# ALTER TABLE would implicitly commit and split the publishing transaction
STAGED_GRANTS = Table(
    "tmp_pe_grants",
    _staging_metadata,
    Column("grant_key", String(64), primary_key=True),
    Column("principal_fq_name", String(512)),
    Column("resource_fq_name", String(512)),
    prefixes=["TEMPORARY"],
)
STAGED_IDS = Table(
    "tmp_pe_ids",
    _staging_metadata,
    Column("grant_id", Integer, primary_key=True, autoincrement=False),
    prefixes=["TEMPORARY"],
)


@dataclass
class SnapshotDiff:
    added: BitMap
    removed: BitMap
    unchanged_count: int


@dataclass
class ExpiryResult:
    expired: int
    unreferenced_grant_ids: BitMap
    # garbage collection stops if an evaluation stores a newer snapshot meanwhile
    latest_snapshot_id: int | None


class PolicyEvaluatorSnapshotRepository:

    @staticmethod
    def drop_staged(connection: Connection, *tables: Table) -> None:
        # plain DROP TABLE implicitly commits on MySQL
        temporary: str = "TEMPORARY " if connection.dialect.name == "mysql" else ""
        for table in tables:
            connection.execute(text(f"DROP {temporary}TABLE IF EXISTS {table.name}"))

    @staticmethod
    def create_staged(connection: Connection, *tables: Table) -> None:
        # a failed run rolls back the CREATE on Postgres but leaves MySQL temp tables on the pooled connection
        PolicyEvaluatorSnapshotRepository.drop_staged(connection, *tables)
        for table in tables:
            table.create(connection)

    @staticmethod
    def load_staged(connection: Connection, table: Table, rows: Iterable[tuple]) -> None:
        names: list[str] = [column.name for column in table.columns]
        if connection.dialect.name == "postgresql":
            with connection.connection.cursor() as cursor:
                with cursor.copy(
                    f"COPY {table.name} ({', '.join(names)}) FROM STDIN"
                ) as copy:
                    for row in rows:
                        copy.write_row(row)
            # temp tables are never auto-analyzed
            connection.execute(text(f"ANALYZE {table.name}"))
            return
        for batch in batched(rows, LOAD_BATCH_SIZE):
            connection.execute(table.insert(), [dict(zip(names, row)) for row in batch])

    @staticmethod
    def lock_state(session, platform: str, action: str) -> PolicyEvaluatorStateDbo:
        """The scope's state row, locked until commit: serializes evaluation, activation and GC."""
        state: PolicyEvaluatorStateDbo | None = session.scalars(
            select(PolicyEvaluatorStateDbo)
            .where(
                PolicyEvaluatorStateDbo.platform == platform,
                PolicyEvaluatorStateDbo.action == action,
            )
            .with_for_update()
        ).one_or_none()
        if state is None:
            # shortcut: two first-ever runs of a scope race on this insert and one fails; rerun it
            state = PolicyEvaluatorStateDbo(platform=platform, action=action, pinned=False)
            session.add(state)
            session.flush()
        return state

    @staticmethod
    def staged_bitmap(connection: Connection) -> BitMap:
        bitmap: BitMap = BitMap()
        # on the statement: Connection.execution_options would stream every later statement too
        result = connection.execute(
            select(STAGED_IDS.c.grant_id).execution_options(
                stream_results=True, yield_per=STREAM_BATCH_SIZE
            )
        )
        for partition in result.scalars().partitions():
            bitmap.update(partition)
        return bitmap

    @staticmethod
    def store_snapshot(
        session,
        state: PolicyEvaluatorStateDbo,
        bitmap: BitMap,
        bundle_e_tag: str,
        bundle_policy_hash: str,
    ) -> PolicyEvaluatorSnapshotDbo:
        membership: bytes = bitmap.serialize()
        snapshot = PolicyEvaluatorSnapshotDbo(
            platform=state.platform,
            action=state.action,
            bundle_e_tag=bundle_e_tag,
            bundle_policy_hash=bundle_policy_hash,
            membership=membership,
            cardinality=len(bitmap),
            checksum=hashlib.sha256(membership).hexdigest(),
            format_version=SNAPSHOT_FORMAT_VERSION,
            status=COMMITTED,
        )
        session.add(snapshot)
        session.flush()
        state.latest_snapshot_id = snapshot.id
        return snapshot

    @staticmethod
    def apply_staged_ids(
        connection: Connection,
        platform: str,
        action: str,
        bundle_e_tag: str,
        bundle_policy_hash: str,
    ) -> Tuple[int, int]:
        """
        Make policy_evaluator_results hold exactly the grants in tmp_pe_ids for the scope.
        Only differing rows are written; consumes tmp_pe_ids. Returns (added, removed).
        """
        results = PolicyEvaluatorResultDbo.__table__
        grants = PolicyEvaluatorGrantDbo.__table__
        staged = STAGED_IDS
        removed: int = connection.execute(
            delete(results).where(
                results.c.platform == platform,
                results.c.action == action,
                ~select(1)
                .select_from(staged)
                .where(staged.c.grant_id == results.c.id)
                .exists(),
            )
        ).rowcount
        # drop ids that already have a row, so the insert below never reads the table it writes to
        connection.execute(
            delete(staged).where(
                select(1)
                .select_from(results)
                .where(results.c.id == staged.c.grant_id)
                .exists()
            )
        )
        added: int = connection.execute(
            # SQLAlchemy reports -1 for an INSERT's rowcount unless asked to keep it
            insert(results)
            .execution_options(preserve_rowcount=True)
            .from_select(
                [
                    "id",
                    "principal_fq_name",
                    "resource_fq_name",
                    "platform",
                    "action",
                    "bundle_e_tag",
                    "bundle_policy_hash",
                ],
                select(
                    grants.c.id,
                    grants.c.principal_fq_name,
                    grants.c.resource_fq_name,
                    grants.c.platform,
                    grants.c.action,
                    literal(bundle_e_tag),
                    literal(bundle_policy_hash),
                )
                .select_from(staged.join(grants, grants.c.id == staged.c.grant_id))
                # id order appends to the results' primary key instead of splitting random pages
                .order_by(grants.c.id),
            )
        ).rowcount
        return added, removed

    @staticmethod
    def load(session, snapshot_id: int) -> Tuple[PolicyEvaluatorSnapshotDbo, BitMap]:
        """A retained snapshot and its membership, verified against its checksum and cardinality."""
        snapshot: PolicyEvaluatorSnapshotDbo | None = session.get(
            PolicyEvaluatorSnapshotDbo, snapshot_id
        )
        if snapshot is None or snapshot.status != COMMITTED or snapshot.membership is None:
            raise ValueError(f"Snapshot {snapshot_id} does not exist or has expired")
        if snapshot.format_version != SNAPSHOT_FORMAT_VERSION:
            raise ValueError(
                f"Snapshot {snapshot_id} has unsupported format version {snapshot.format_version}"
            )
        if hashlib.sha256(snapshot.membership).hexdigest() != snapshot.checksum:
            raise ValueError(f"Snapshot {snapshot_id} is corrupted: checksum mismatch")
        bitmap: BitMap = BitMap.deserialize(snapshot.membership)
        if len(bitmap) != snapshot.cardinality:
            raise ValueError(
                f"Snapshot {snapshot_id} is corrupted: {len(bitmap)} members, expected {snapshot.cardinality}"
            )
        return snapshot, bitmap

    @staticmethod
    def list_snapshots(session, platform: str, action: str) -> list[PolicyEvaluatorSnapshotDbo]:
        return list(
            session.scalars(
                select(PolicyEvaluatorSnapshotDbo)
                .options(defer(PolicyEvaluatorSnapshotDbo.membership))
                .where(
                    PolicyEvaluatorSnapshotDbo.platform == platform,
                    PolicyEvaluatorSnapshotDbo.action == action,
                )
                .order_by(PolicyEvaluatorSnapshotDbo.id.desc())
            )
        )

    @staticmethod
    def get_state(session, platform: str, action: str) -> PolicyEvaluatorStateDbo | None:
        return session.get(PolicyEvaluatorStateDbo, (platform, action))

    @staticmethod
    def diff(session, from_snapshot_id: int, to_snapshot_id: int) -> SnapshotDiff:
        _, source = PolicyEvaluatorSnapshotRepository.load(session, from_snapshot_id)
        _, target = PolicyEvaluatorSnapshotRepository.load(session, to_snapshot_id)
        return SnapshotDiff(
            added=target - source,
            removed=source - target,
            unchanged_count=source.intersection_cardinality(target),
        )

    @staticmethod
    def get_grants(session, grant_ids: Iterable[int]) -> list[PolicyEvaluatorGrantDbo]:
        """Payloads of up to a page of grant ids, current or not, in id order."""
        return list(
            session.scalars(
                select(PolicyEvaluatorGrantDbo)
                .where(PolicyEvaluatorGrantDbo.id.in_(list(grant_ids)))
                .order_by(PolicyEvaluatorGrantDbo.id)
            )
        )

    @staticmethod
    def activate(session, platform: str, action: str, snapshot_id: int) -> Tuple[int, int]:
        """
        Roll back or forward: make the snapshot the current grants. Activating anything but
        the latest snapshot pins it, so later evaluations are stored but not applied.
        Returns (added, removed).
        """
        state = PolicyEvaluatorSnapshotRepository.lock_state(session, platform, action)
        snapshot, bitmap = PolicyEvaluatorSnapshotRepository.load(session, snapshot_id)
        if (snapshot.platform, snapshot.action) != (platform, action):
            raise ValueError(
                f"Snapshot {snapshot_id} belongs to {snapshot.platform}/{snapshot.action}, not {platform}/{action}"
            )
        connection: Connection = session.connection()
        PolicyEvaluatorSnapshotRepository.create_staged(connection, STAGED_IDS)
        PolicyEvaluatorSnapshotRepository.load_staged(
            connection, STAGED_IDS, ((grant_id,) for grant_id in bitmap)
        )
        added, removed = PolicyEvaluatorSnapshotRepository.apply_staged_ids(
            connection=connection,
            platform=platform,
            action=action,
            bundle_e_tag=snapshot.bundle_e_tag,
            bundle_policy_hash=snapshot.bundle_policy_hash,
        )
        PolicyEvaluatorSnapshotRepository.drop_staged(connection, STAGED_IDS)
        state.active_snapshot_id = snapshot.id
        state.pinned = snapshot.id != state.latest_snapshot_id
        return added, removed

    @staticmethod
    def expire(session, platform: str, action: str, retain: int) -> ExpiryResult:
        """
        Expire all but the latest `retain` snapshots (never the active one) and find the grants
        no retained snapshot references.
        """
        if retain < 1:
            raise ValueError(f"retain must be at least 1, got {retain}")
        state = PolicyEvaluatorSnapshotRepository.lock_state(session, platform, action)
        snapshots: list[PolicyEvaluatorSnapshotDbo] = list(
            session.scalars(
                select(PolicyEvaluatorSnapshotDbo)
                .where(
                    PolicyEvaluatorSnapshotDbo.platform == platform,
                    PolicyEvaluatorSnapshotDbo.action == action,
                    PolicyEvaluatorSnapshotDbo.status == COMMITTED,
                )
                .order_by(PolicyEvaluatorSnapshotDbo.id.desc())
            )
        )
        retained: BitMap = BitMap()
        expired: int = 0
        for position, snapshot in enumerate(snapshots):
            if position < retain or snapshot.id == state.active_snapshot_id:
                # load() verifies it: a corrupt snapshot must stop GC, not shrink the union
                retained |= PolicyEvaluatorSnapshotRepository.load(session, snapshot.id)[1]
            else:
                snapshot.status = EXPIRED
                snapshot.membership = None
                expired += 1

        grants = PolicyEvaluatorGrantDbo.__table__
        scope_ids: BitMap = BitMap()
        result = session.connection().execute(
            select(grants.c.id)
            .where(grants.c.platform == platform, grants.c.action == action)
            .execution_options(stream_results=True, yield_per=STREAM_BATCH_SIZE)
        )
        for partition in result.scalars().partitions():
            scope_ids.update(partition)
        return ExpiryResult(
            expired=expired,
            unreferenced_grant_ids=scope_ids - retained,
            latest_snapshot_id=state.latest_snapshot_id,
        )

    @staticmethod
    def delete_grants(
        session, platform: str, action: str, grant_ids: list[int], latest_snapshot_id: int | None
    ) -> int | None:
        """
        Delete unreferenced grants found by expire(); None if a newer snapshot was stored since,
        as it may reference them.
        """
        state = PolicyEvaluatorSnapshotRepository.lock_state(session, platform, action)
        if state.latest_snapshot_id != latest_snapshot_id:
            return None
        grants = PolicyEvaluatorGrantDbo.__table__
        results = PolicyEvaluatorResultDbo.__table__
        return session.execute(
            delete(grants).where(
                grants.c.id.in_(grant_ids),
                # the foreign key also forbids it; this keeps a stale id from failing the batch
                ~select(1).select_from(results).where(results.c.id == grants.c.id).exists(),
            )
        ).rowcount
