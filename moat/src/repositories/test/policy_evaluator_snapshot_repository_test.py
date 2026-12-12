import importlib.util
from pathlib import Path

import pytest
from database import Database
from models import (
    PolicyEvaluatorGrantDbo,
    PolicyEvaluatorSnapshotDbo,
    PolicyEvaluatorStateDbo,
    grant_key,
)
from repositories import PolicyEvaluatorSnapshotRepository
from sqlalchemy import text

from .policy_evaluator_result_repository_test import ACTION, current, delete_scope, merge

# reference dataset: which records each version holds, covering records that disappear and return
VERSIONS: dict[int, set[str]] = {
    1: {"A", "B", "C"},
    2: {"A", "B", "D"},
    3: {"A", "D", "E"},
    4: {"A", "B", "D"},
    5: {"A", "D", "F"},
}


def grant(record: str) -> tuple[str, str]:
    return f"user.{record}", f"cat.sch.{record}"


def record(principal_fq_name: str) -> str:
    return principal_fq_name.removeprefix("user.")


def ingest_versions(database: Database, platform: str) -> dict[int, int]:
    """Merge V1..V5 and return their snapshot ids."""
    return {
        version: merge(
            database, platform, [grant(name) for name in sorted(records)], version
        ).snapshot_id
        for version, records in VERSIONS.items()
    }


def snapshot_records(session, snapshot_id: int) -> set[str]:
    _, bitmap = PolicyEvaluatorSnapshotRepository.load(session, snapshot_id)
    return {
        record(row.principal_fq_name)
        for row in PolicyEvaluatorSnapshotRepository.get_grants(session, bitmap)
    }


def current_records(database: Database, platform: str) -> set[str]:
    return {record(principal) for principal, _ in current(database, platform)}


def test_history_and_diff_of_reference_versions(database_empty: Database) -> None:
    platform = "snapshot-history-platform"
    ids = ingest_versions(database_empty, platform)

    with database_empty.Session.begin() as session:
        for version, records in VERSIONS.items():
            assert snapshot_records(session, ids[version]) == records

        def names(bitmap) -> set[str]:
            return {
                record(row.principal_fq_name)
                for row in PolicyEvaluatorSnapshotRepository.get_grants(session, bitmap)
            }

        diff = PolicyEvaluatorSnapshotRepository.diff(session, ids[1], ids[5])
        assert (names(diff.added), names(diff.removed), diff.unchanged_count) == ({"D", "F"}, {"B", "C"}, 1)
        diff = PolicyEvaluatorSnapshotRepository.diff(session, ids[2], ids[4])
        assert (len(diff.added), len(diff.removed), diff.unchanged_count) == (0, 0, 3)
        diff = PolicyEvaluatorSnapshotRepository.diff(session, ids[5], ids[1])
        assert (names(diff.added), names(diff.removed)) == ({"B", "C"}, {"D", "F"})
        diff = PolicyEvaluatorSnapshotRepository.diff(session, ids[3], ids[3])
        assert (len(diff.added), len(diff.removed), diff.unchanged_count) == (0, 0, 3)

        # six distinct records across five versions; returning B kept its id
        assert session.query(PolicyEvaluatorGrantDbo).filter_by(platform=platform).count() == 6
        delete_scope(session, platform)


def test_rollback_pins_until_promoted(database_empty: Database) -> None:
    platform = "snapshot-rollback-platform"
    ids = ingest_versions(database_empty, platform)

    with database_empty.Session.begin() as session:
        added, removed = PolicyEvaluatorSnapshotRepository.activate(
            session, platform, ACTION, ids[2]
        )
    # V5 {A, D, F} -> V2 {A, B, D}
    assert (added, removed) == (1, 1)
    assert current_records(database_empty, platform) == {"A", "B", "D"}

    # pinned: a new evaluation is stored as latest but not applied
    counts = merge(database_empty, platform, [grant("G")], version=6)
    assert counts.applied is False
    assert current_records(database_empty, platform) == {"A", "B", "D"}
    with database_empty.Session.begin() as session:
        state = session.get(PolicyEvaluatorStateDbo, (platform, ACTION))
        assert (state.active_snapshot_id, state.latest_snapshot_id, state.pinned) == (
            ids[2],
            counts.snapshot_id,
            True,
        )

    # promote = activate the latest
    with database_empty.Session.begin() as session:
        PolicyEvaluatorSnapshotRepository.activate(session, platform, ACTION, counts.snapshot_id)
    assert current_records(database_empty, platform) == {"G"}
    with database_empty.Session.begin() as session:
        assert session.get(PolicyEvaluatorStateDbo, (platform, ACTION)).pinned is False
        with pytest.raises(ValueError, match="belongs to"):
            PolicyEvaluatorSnapshotRepository.activate(session, "another-platform", ACTION, ids[1])
        delete_scope(session, platform)


def test_expire_and_delete_unreferenced_grants(database_empty: Database) -> None:
    platform = "snapshot-gc-platform"
    ids = ingest_versions(database_empty, platform)
    with database_empty.Session.begin() as session:
        PolicyEvaluatorSnapshotRepository.activate(session, platform, ACTION, ids[1])

    with database_empty.Session.begin() as session:
        expiry = PolicyEvaluatorSnapshotRepository.expire(session, platform, ACTION, retain=2)
    # V4 and V5 are the latest two, V1 is active; V2 and V3 expire, so only E is unreferenced
    assert expiry.expired == 2
    with database_empty.Session.begin() as session:
        assert {
            record(row.principal_fq_name)
            for row in PolicyEvaluatorSnapshotRepository.get_grants(
                session, expiry.unreferenced_grant_ids
            )
        } == {"E"}
        with pytest.raises(ValueError, match="expired"):
            PolicyEvaluatorSnapshotRepository.load(session, ids[2])
        assert snapshot_records(session, ids[1]) == VERSIONS[1]

    with database_empty.Session.begin() as session:
        assert PolicyEvaluatorSnapshotRepository.delete_grants(
            session, platform, ACTION, list(expiry.unreferenced_grant_ids), expiry.latest_snapshot_id
        ) == 1
        assert session.query(PolicyEvaluatorGrantDbo).filter_by(platform=platform).count() == 5

    # a snapshot stored after expire() may reference the candidates
    with database_empty.Session.begin() as session:
        stale = PolicyEvaluatorSnapshotRepository.expire(session, platform, ACTION, retain=2)
    merge(database_empty, platform, [grant("A")], version=7)
    with database_empty.Session.begin() as session:
        assert PolicyEvaluatorSnapshotRepository.delete_grants(
            session, platform, ACTION, list(stale.unreferenced_grant_ids), stale.latest_snapshot_id
        ) is None
        delete_scope(session, platform)


def test_load_rejects_corrupted_snapshot(database_empty: Database) -> None:
    platform = "snapshot-corrupt-platform"
    snapshot_id = merge(database_empty, platform, [grant("A")], version=1).snapshot_id
    with database_empty.Session.begin() as session:
        snapshot = session.get(PolicyEvaluatorSnapshotDbo, snapshot_id)
        snapshot.checksum = "0" * 64
        session.flush()
        with pytest.raises(ValueError, match="checksum"):
            PolicyEvaluatorSnapshotRepository.load(session, snapshot_id)
        delete_scope(session, platform)


def test_grant_key_sql_matches_python(database_empty: Database) -> None:
    """The migration computes keys of existing rows in SQL; they must equal the Python keys."""
    path = Path(__file__).parents[2] / "alembic/versions/7ab53f5a1b04_policy_evaluator_snapshots.py"
    spec = importlib.util.spec_from_file_location("snapshots_migration", path)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)

    names = ("trino", "FilterTables", "user.zoë", "cat.schéma.表")
    with database_empty.Session.begin() as session:
        dialect: str = session.get_bind().dialect.name
        sql_key = session.execute(
            text(
                f"SELECT {migration._grant_key_sql(dialect)} FROM "
                "(SELECT :p AS platform, :a AS action, :u AS principal_fq_name, :r AS resource_fq_name) AS g"
            ),
            dict(zip("paur", names)),
        ).scalar_one()
    assert sql_key == grant_key(*names)
