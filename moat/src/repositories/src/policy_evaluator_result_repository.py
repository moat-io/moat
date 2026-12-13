from dataclasses import dataclass
from datetime import datetime
from typing import Tuple

from models import (
    OpaBundleDbo,
    PolicyEvaluatorGrantDbo,
    PolicyEvaluatorResultDbo,
    grant_key,
)
from pyroaring import BitMap
from sqlalchemy import and_, delete, desc, insert, literal, or_, select, text
from sqlalchemy.orm import Query

from .policy_evaluator_snapshot_repository import (
    STAGED_GRANTS,
    STAGED_IDS,
    PolicyEvaluatorSnapshotRepository,
)
from .repository_base import RepositoryBase


@dataclass
class MergeResultCounts:
    # grants never stored before, including in history
    new_grants: int = 0
    added: int = 0
    removed: int = 0
    snapshot_id: int | None = None
    # false while a rollback pins an older snapshot
    applied: bool = True


class PolicyEvaluatorResultRepository(RepositoryBase):

    @staticmethod
    def get_all_with_search_and_pagination(
        session,
        sort_col_name: str,
        page_number: int,
        page_size: int,
        sort_ascending: bool = True,
        search_term: str = "",
        platform: str | None = None,
        resource_prefix: str | None = None,
        newer_than: datetime | None = None,
    ) -> Tuple[int, list[PolicyEvaluatorResultDbo]]:
        sort_columns = {
            "platform": PolicyEvaluatorResultDbo.platform,
            "principal_fq_name": PolicyEvaluatorResultDbo.principal_fq_name,
            "resource_fq_name": PolicyEvaluatorResultDbo.resource_fq_name,
            "record_created_date": PolicyEvaluatorResultDbo.record_created_date,
        }
        sort_column = sort_columns.get(
            sort_col_name, PolicyEvaluatorResultDbo.record_created_date
        )

        query: Query = session.query(PolicyEvaluatorResultDbo)
        if platform:
            query = query.filter(PolicyEvaluatorResultDbo.platform == platform)
        if resource_prefix:
            query = query.filter(
                PolicyEvaluatorResultDbo.resource_fq_name.startswith(
                    resource_prefix, autoescape=True
                )
            )
        if newer_than:
            query = query.filter(
                PolicyEvaluatorResultDbo.record_created_date > newer_than
            )
        if search_term:
            for term in search_term.split():
                wildcard: str = f"%{term}%"
                query = query.filter(
                    or_(
                        PolicyEvaluatorResultDbo.principal_fq_name.ilike(wildcard),
                        PolicyEvaluatorResultDbo.resource_fq_name.ilike(wildcard),
                    )
                )

        total_count: int = query.count()
        ordering = sort_column if sort_ascending else desc(sort_column)
        rows: list[PolicyEvaluatorResultDbo] = (
            query.order_by(ordering, PolicyEvaluatorResultDbo.id)
            .offset(page_number * page_size)
            .limit(page_size)
            .all()
        )
        return total_count, rows

    @staticmethod
    def merge_results(
        session,
        platform: str,
        action: str,
        grants: list[Tuple[str, str]],
        opa_bundle: OpaBundleDbo,
    ) -> MergeResultCounts:
        """
        Store the freshly computed set of allowed (principal_fq_name, resource_fq_name)
        grants for a platform/action as a new snapshot, and make policy_evaluator_results
        hold exactly those grants unless a rollback pinned an older snapshot.

        * grants never seen before are added to policy_evaluator_grants
        * returning grants reuse their stored id
        * current grants no longer allowed are deleted, new ones inserted; others are untouched

        Everything happens in the caller's transaction, so a failure leaves no trace.
        """
        # set based, as millions of grants are too many to load as ORM objects
        snapshots = PolicyEvaluatorSnapshotRepository
        stored = PolicyEvaluatorGrantDbo.__table__
        staged = STAGED_GRANTS
        connection = session.connection()
        state = snapshots.lock_state(session=session, platform=platform, action=action)
        # in key order, so the staged primary key and the grants' unique index fill page by page
        # instead of touching a random page per row
        rows: list[Tuple[str, str, str]] = sorted(
            {
                (grant_key(platform, action, principal, resource), principal, resource)
                for principal, resource in grants
            }
        )

        snapshots.create_staged(connection, staged, STAGED_IDS)
        snapshots.load_staged(connection, staged, rows)
        if connection.dialect.name == "postgresql":
            # stale stats on the stored tables make the planner pick a nested loop over millions of rows
            connection.execute(
                text(f"ANALYZE {stored.name}, {PolicyEvaluatorResultDbo.__tablename__}")
            )

        same_grant = and_(
            stored.c.grant_key == staged.c.grant_key,
            stored.c.platform == platform,
            stored.c.action == action,
            stored.c.principal_fq_name == staged.c.principal_fq_name,
            stored.c.resource_fq_name == staged.c.resource_fq_name,
        )
        connection.execute(
            insert(STAGED_IDS).from_select(
                ["grant_id"], select(stored.c.id).select_from(staged.join(stored, same_grant))
            )
        )
        # leave only unseen grants staged, so the insert below never reads the table it writes to
        connection.execute(
            delete(staged).where(
                select(1)
                .select_from(stored)
                .where(stored.c.grant_key == staged.c.grant_key)
                .exists()
            )
        )
        counts: MergeResultCounts = MergeResultCounts()
        counts.new_grants = connection.execute(
            # SQLAlchemy reports -1 for an INSERT's rowcount unless asked to keep it
            insert(stored)
            .execution_options(preserve_rowcount=True)
            .from_select(
                [
                    "grant_key",
                    "platform",
                    "action",
                    "principal_fq_name",
                    "resource_fq_name",
                    "bundle_e_tag",
                    "bundle_policy_hash",
                ],
                select(
                    staged.c.grant_key,
                    literal(platform),
                    literal(action),
                    staged.c.principal_fq_name,
                    staged.c.resource_fq_name,
                    literal(opa_bundle.e_tag),
                    literal(opa_bundle.policy_hash),
                ).order_by(staged.c.grant_key),
            )
        ).rowcount
        connection.execute(
            insert(STAGED_IDS).from_select(
                ["grant_id"],
                select(stored.c.id).select_from(
                    staged.join(stored, stored.c.grant_key == staged.c.grant_key)
                ),
            )
        )

        bitmap: BitMap = snapshots.staged_bitmap(connection)
        if len(bitmap) != len(rows):
            # a stored grant shares a key with a staged one but not its names
            raise RuntimeError(
                f"Resolved {len(bitmap)} grant ids for {len(rows)} grants: grant_key collision"
            )
        snapshot = snapshots.store_snapshot(
            session=session,
            state=state,
            bitmap=bitmap,
            bundle_e_tag=opa_bundle.e_tag,
            bundle_policy_hash=opa_bundle.policy_hash,
        )
        counts.snapshot_id = snapshot.id
        if state.pinned:
            counts.applied = False
        else:
            counts.added, counts.removed = snapshots.apply_staged_ids(
                connection=connection,
                platform=platform,
                action=action,
                bundle_e_tag=opa_bundle.e_tag,
                bundle_policy_hash=opa_bundle.policy_hash,
            )
            state.active_snapshot_id = snapshot.id
        # dropped only on success: after an error the Postgres transaction refuses statements,
        # and create_staged clears what a failed MySQL run leaves behind
        snapshots.drop_staged(connection, staged, STAGED_IDS)
        return counts
