from database import Database
from models import PolicyEvaluatorResultDbo
from repositories import PolicyEvaluatorResultRepository


def test_get_all_with_search_and_pagination(database_empty: Database) -> None:
    with database_empty.Session.begin() as session:
        rows = [
            PolicyEvaluatorResultDbo(
                principal_fq_name="acl-test-principal-a",
                resource_fq_name="acl-test-resource-z",
                platform="acl-test-platform",
                action="FilterTables",
                active=True,
            ),
            PolicyEvaluatorResultDbo(
                principal_fq_name="acl-test-principal-b",
                resource_fq_name="acl-test-resource-a",
                platform="acl-test-platform",
                action="FilterTables",
                active=False,
            ),
            PolicyEvaluatorResultDbo(
                principal_fq_name="another-principal",
                resource_fq_name="acl-test-resource-b",
                platform="acl-test-platform",
                action="FilterTables",
                active=True,
            ),
        ]
        session.add_all(rows)
        session.flush()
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
        assert page[0].active is False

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

        session.query(PolicyEvaluatorResultDbo).filter(
            PolicyEvaluatorResultDbo.id.in_(row_ids)
        ).delete(synchronize_session=False)


def test_get_active_grants_by_platform_streams_only_active_platform_rows(
    database_empty: Database,
) -> None:
    platform = "streaming-acl-test"
    with database_empty.Session.begin() as session:
        rows = [
            PolicyEvaluatorResultDbo(
                principal_fq_name="user.b",
                resource_fq_name="cat.sch.table",
                platform=platform,
                action="FilterTables",
                active=True,
            ),
            PolicyEvaluatorResultDbo(
                principal_fq_name="user.a",
                resource_fq_name="cat.sch.table.col",
                platform=platform,
                action="SelectFromColumns",
                active=True,
            ),
            PolicyEvaluatorResultDbo(
                principal_fq_name="user.a",
                resource_fq_name="cat.sch.other",
                platform=platform,
                action="FilterTables",
                active=False,
            ),
            PolicyEvaluatorResultDbo(
                principal_fq_name="user.a",
                resource_fq_name="cat.sch.table",
                platform="another-streaming-acl-test",
                action="FilterTables",
                active=True,
            ),
        ]
        session.add_all(rows)

    with database_empty.Session() as session:
        grants = PolicyEvaluatorResultRepository.get_active_grants_by_platform(
            session=session, platform=platform
        )
        assert iter(grants) is grants
        assert list(grants) == [
            ("user.a", "cat.sch.table.col", "SelectFromColumns"),
            ("user.b", "cat.sch.table", "FilterTables"),
        ]

    with database_empty.Session.begin() as session:
        session.query(PolicyEvaluatorResultDbo).filter(
            PolicyEvaluatorResultDbo.platform.in_(
                [platform, "another-streaming-acl-test"]
            )
        ).delete(synchronize_session=False)


def test_merge_results_inserts_deactivates_and_reactivates(
    database_empty: Database,
) -> None:
    from datetime import datetime, timedelta, timezone

    from models import OpaBundleDbo

    platform = "merge-test-platform"
    action = "FilterTables"
    bundle_1 = OpaBundleDbo(e_tag="etag-1", policy_hash="hash-1")
    bundle_2 = OpaBundleDbo(e_tag="etag-2", policy_hash="hash-2")
    bundle_3 = OpaBundleDbo(e_tag="etag-3", policy_hash="hash-3")

    with database_empty.Session.begin() as session:
        counts_1 = PolicyEvaluatorResultRepository.merge_results(
            session=session,
            platform=platform,
            action=action,
            grants=[("user.alice", "cat.sch.t1"), ("user.alice", "cat.sch.t2")],
            opa_bundle=bundle_1,
        )
        assert (counts_1.inserted, counts_1.reactivated, counts_1.deactivated) == (
            2,
            0,
            0,
        )

        old_ts = datetime.now(timezone.utc) - timedelta(days=2)
        for row in (
            session.query(PolicyEvaluatorResultDbo)
            .filter(PolicyEvaluatorResultDbo.platform == platform)
            .all()
        ):
            row.record_updated_date = old_ts

    # Revoke t2 -> deactivated=1, record_updated_date refreshed
    with database_empty.Session.begin() as session:
        counts_2 = PolicyEvaluatorResultRepository.merge_results(
            session=session,
            platform=platform,
            action=action,
            grants=[("user.alice", "cat.sch.t1")],
            opa_bundle=bundle_2,
        )
        assert (counts_2.inserted, counts_2.reactivated, counts_2.deactivated) == (
            0,
            0,
            1,
        )
        t2_row = (
            session.query(PolicyEvaluatorResultDbo)
            .filter_by(platform=platform, resource_fq_name="cat.sch.t2")
            .one()
        )
        assert t2_row.active is False
        assert t2_row.bundle_e_tag == "etag-2"
        assert t2_row.record_updated_date > old_ts
        t2_row.record_updated_date = old_ts

    # Re-grant t2 and add t3 -> inserted=1, reactivated=1
    with database_empty.Session.begin() as session:
        counts_3 = PolicyEvaluatorResultRepository.merge_results(
            session=session,
            platform=platform,
            action=action,
            grants=[
                ("user.alice", "cat.sch.t1"),
                ("user.alice", "cat.sch.t2"),
                ("user.alice", "cat.sch.t3"),
            ],
            opa_bundle=bundle_3,
        )
        assert (counts_3.inserted, counts_3.reactivated, counts_3.deactivated) == (
            1,
            1,
            0,
        )
        t2_row = (
            session.query(PolicyEvaluatorResultDbo)
            .filter_by(platform=platform, resource_fq_name="cat.sch.t2")
            .one()
        )
        assert t2_row.active is True
        assert t2_row.bundle_e_tag == "etag-3"
        assert t2_row.bundle_policy_hash == "hash-3"
        assert t2_row.record_updated_date > old_ts

        session.query(PolicyEvaluatorResultDbo).filter_by(platform=platform).delete(
            synchronize_session=False
        )
