from database import Database
from models import (
    OpaBundleDbo,
    PolicyEvaluatorGrantDbo,
    PolicyEvaluatorResultDbo,
    PolicyEvaluatorSnapshotDbo,
    PolicyEvaluatorStateDbo,
)
from repositories import PolicyEvaluatorResultRepository
from test.policy_evaluator_grants import add_current_grants, remove_grants


def test_get_all_with_search_and_pagination(database_empty: Database) -> None:
    with database_empty.Session.begin() as session:
        rows = add_current_grants(session, [
            dict(
                principal_fq_name="acl-test-principal-a",
                resource_fq_name="acl-test-resource-z",
                platform="acl-test-platform",
                action="FilterTables",
            ),
            dict(
                principal_fq_name="acl-test-principal-b",
                resource_fq_name="acl-test-resource-a",
                platform="acl-test-platform",
                action="FilterTables",
            ),
            dict(
                principal_fq_name="another-principal",
                resource_fq_name="acl-test-resource-b",
                platform="acl-test-platform",
                action="FilterTables",
            ),
        ])
        row_ids: list[int] = [row.id for row in rows]

        result_count, page = (
            PolicyEvaluatorResultRepository.get_all_with_search_and_pagination(
                session=session,
                sort_col_name="resource_fq_name",
                sort_ascending=True,
                page_number=0,
                page_size=1,
                search_term="acl-test",
            )
        )
        assert result_count == 3
        assert len(page) == 1
        assert page[0].resource_fq_name == "acl-test-resource-a"

        _, descending_page = (
            PolicyEvaluatorResultRepository.get_all_with_search_and_pagination(
                session=session,
                sort_col_name="resource_fq_name",
                sort_ascending=False,
                page_number=0,
                page_size=2,
                search_term="acl-test",
            )
        )
        assert [row.resource_fq_name for row in descending_page] == [
            "acl-test-resource-z",
            "acl-test-resource-b",
        ]

        result_count, matching_rows = (
            PolicyEvaluatorResultRepository.get_all_with_search_and_pagination(
                session=session,
                sort_col_name="resource_fq_name",
                page_number=0,
                page_size=10,
                search_term="another acl-test-resource-b",
            )
        )
        assert result_count == 1
        assert matching_rows[0].principal_fq_name == "another-principal"

        result_count, no_matching_rows = (
            PolicyEvaluatorResultRepository.get_all_with_search_and_pagination(
                session=session,
                sort_col_name="resource_fq_name",
                page_number=0,
                page_size=10,
                search_term="another acl-test-resource-a",
            )
        )
        assert result_count == 0
        assert no_matching_rows == []

        remove_grants(session, row_ids)


ACTION = "FilterTables"


def delete_scope(session, platform: str) -> None:
    for dbo in (
        PolicyEvaluatorResultDbo,
        PolicyEvaluatorGrantDbo,
        PolicyEvaluatorSnapshotDbo,
        PolicyEvaluatorStateDbo,
    ):
        session.query(dbo).filter(dbo.platform == platform).delete(synchronize_session=False)


def merge(database: Database, platform: str, grants: list, version: int):
    with database.Session.begin() as session:
        return PolicyEvaluatorResultRepository.merge_results(
            session=session,
            platform=platform,
            action=ACTION,
            grants=grants,
            opa_bundle=OpaBundleDbo(e_tag=f"etag-{version}", policy_hash=f"hash-{version}"),
        )


def current(database: Database, platform: str) -> dict[tuple[str, str], PolicyEvaluatorResultDbo]:
    with database.Session.begin() as session:
        rows = session.query(PolicyEvaluatorResultDbo).filter_by(platform=platform).all()
        session.expunge_all()
    return {(row.principal_fq_name, row.resource_fq_name): row for row in rows}


def test_merge_results_keeps_only_current_grants_and_stores_snapshots(
    database_empty: Database,
) -> None:
    platform = "merge-test-platform"
    t1, t2, t3 = (("user.alice", f"cat.sch.t{n}") for n in (1, 2, 3))

    counts_1 = merge(database_empty, platform, [t1, t2, t1], version=1)
    assert (counts_1.new_grants, counts_1.added, counts_1.removed, counts_1.applied) == (2, 2, 0, True)
    first = current(database_empty, platform)
    assert set(first) == {t1, t2}
    assert first[t1].bundle_e_tag == "etag-1"

    # revoking t2 deletes its row; t1 is untouched
    counts_2 = merge(database_empty, platform, [t1], version=2)
    assert (counts_2.new_grants, counts_2.added, counts_2.removed) == (0, 0, 1)
    second = current(database_empty, platform)
    assert set(second) == {t1}
    assert second[t1].bundle_e_tag == "etag-1"
    assert second[t1].record_updated_date == first[t1].record_updated_date

    # a returning grant keeps its id; only t3 is new
    counts_3 = merge(database_empty, platform, [t1, t2, t3], version=3)
    assert (counts_3.new_grants, counts_3.added, counts_3.removed) == (1, 2, 0)
    third = current(database_empty, platform)
    assert set(third) == {t1, t2, t3}
    assert third[t2].id == first[t2].id
    assert third[t2].bundle_e_tag == "etag-3"

    with database_empty.Session.begin() as session:
        assert session.query(PolicyEvaluatorGrantDbo).filter_by(platform=platform).count() == 3
        state = session.get(PolicyEvaluatorStateDbo, (platform, ACTION))
        assert state.active_snapshot_id == state.latest_snapshot_id == counts_3.snapshot_id
        assert [
            snapshot.cardinality
            for snapshot in session.query(PolicyEvaluatorSnapshotDbo)
            .filter_by(platform=platform)
            .order_by(PolicyEvaluatorSnapshotDbo.id)
        ] == [2, 1, 3]
        delete_scope(session, platform)


def test_merge_results_failure_leaves_no_trace(database_empty: Database) -> None:
    platform = "merge-failure-platform"
    merge(database_empty, platform, [("user.alice", "cat.sch.t1")], version=1)

    try:
        with database_empty.Session.begin() as session:
            PolicyEvaluatorResultRepository.merge_results(
                session=session,
                platform=platform,
                action=ACTION,
                grants=[("user.bob", "cat.sch.t2")],
                opa_bundle=OpaBundleDbo(e_tag="etag-2", policy_hash="hash-2"),
            )
            raise RuntimeError("fail before commit")
    except RuntimeError:
        pass

    assert set(current(database_empty, platform)) == {("user.alice", "cat.sch.t1")}
    with database_empty.Session.begin() as session:
        assert session.query(PolicyEvaluatorGrantDbo).filter_by(platform=platform).count() == 1
        assert session.query(PolicyEvaluatorSnapshotDbo).filter_by(platform=platform).count() == 1
    # the next run is unaffected by temp tables a failed run left on the connection
    merge(database_empty, platform, [("user.bob", "cat.sch.t2")], version=3)
    assert set(current(database_empty, platform)) == {("user.bob", "cat.sch.t2")}
    with database_empty.Session.begin() as session:
        delete_scope(session, platform)
