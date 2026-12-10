import json
from unittest import mock
from unittest.mock import Mock

import pytest
import requests
import responses
from database import Database
from models import OpaBundleDbo, PolicyEvaluatorResultDbo, ResourceDbo
from opa.bundle_generator.src.bundle_generator_config import BundleGeneratorConfig
from repositories import PrincipalRepository, ResourceRepository
from services.bundle import BundleService
from services.bundle.src.bundler_config import BundlerConfig

from ..src import policy_evaluator as policy_evaluator_module
from ..src.policy_evaluator import (
    PolicyEvaluator,
    Profile,
    SelfCheckError,
    collect_literals,
    group,
    table_key,
    user_key,
)
from ..src.policy_evaluator_config import PolicyEvaluatorConfig
from . import mock_bundle

OPA_BATCH_URL = "http://localhost:8181/v1/data/moat/trino/batch"


def _seed_facts(database: Database):
    """The active principals and sorted trino table fq_names from the seed data.

    The evaluator lists resources ordered by fq_name and drops non-table object
    types, so OPA batch indices line up with this sorted table list.
    """
    with database.Session.begin() as session:
        _, principals = PrincipalRepository.get_all_active(session=session)
        principal_fq_names = [p.fq_name for p in principals]

        _, resources = ResourceRepository.get_all_by_platform(
            session=session, platform="trino"
        )
        tables = [r.fq_name for r in resources if r.object_type == "table"]

    return principal_fq_names, tables


def _active_results(database: Database) -> list[PolicyEvaluatorResultDbo]:
    with database.Session.begin() as session:
        rows = (
            session.query(PolicyEvaluatorResultDbo)
            .filter(PolicyEvaluatorResultDbo.active == True)
            .all()
        )
        session.expunge_all()
        return rows


def _all_results(database: Database) -> list[PolicyEvaluatorResultDbo]:
    with database.Session.begin() as session:
        rows = session.query(PolicyEvaluatorResultDbo).all()
        session.expunge_all()
        return rows


def test_column_evaluation_stores_only_unmasked_column_decisions():
    evaluator = PolicyEvaluator()
    evaluator.config.group_profiles = False
    evaluator.opa_client.column_masks_batch = Mock(return_value={1})
    grants = evaluator._evaluate_column_grants(
        principals={
            "alice": {"groups": [], "attributes": []},
        },
        data_objects={
            "c.s.t": {"columns": {"id": {}, "secret": {}}},
        },
        rego_texts=[],
        fq_names={"alice": "user/alice"},
        table_grants=[("user/alice", "c.s.t")],
    )
    assert grants == [("user/alice", "c.s.t.id")]
    evaluator.opa_client.column_masks_batch.assert_called_once_with(
        username="alice",
        columns=[("c", "s", "t", "id"), ("c", "s", "t", "secret")],
        path=evaluator.config.opa_column_mask_batch_path,
    )


def test_column_evaluation_checks_grouped_user_sample():
    evaluator = PolicyEvaluator()
    evaluator.config.group_profiles = True
    evaluator.opa_client.column_masks_batch = Mock(
        side_effect=lambda username, **_: {0} if username == "bob" else set()
    )
    principals = {name: {"groups": [], "attributes": []} for name in ("alice", "bob")}
    with pytest.raises(SelfCheckError, match="column decisions"):
        evaluator._evaluate_column_grants(
            principals=principals,
            data_objects={"c.s.t": {"columns": {"id": {}}}},
            rego_texts=[],
            fq_names={"alice": "user/alice", "bob": "user/bob"},
            table_grants=[("user/alice", "c.s.t"), ("user/bob", "c.s.t")],
        )


def _generate_bundle(database: Database, tmp_path) -> OpaBundleDbo:
    with mock.patch.object(BundlerConfig, "bundle_directory", str(tmp_path)):
        with database.Session.begin() as session:
            opa_bundle = BundleService.generate_bundle(
                session=session, platform="trino"
            )
            session.flush()
            session.expunge(opa_bundle)
    return opa_bundle


# the fake OPA answers by position, which only lines up with the tables when nothing is grouped
@mock.patch.object(PolicyEvaluatorConfig, "group_profiles", False)
@mock.patch.object(PolicyEvaluatorConfig, "opa", "shared")
def test_evaluate_merges_and_soft_deletes(database: Database, tmp_path) -> None:
    opa_bundle = _generate_bundle(database, tmp_path)
    principal_fq_names, tables = _seed_facts(database)
    assert len(principal_fq_names) > 0
    assert len(tables) >= 3

    # --- first run: OPA allows the first three tables for every principal ---
    with responses.RequestsMock() as rsps:
        rsps.add(
            responses.POST,
            OPA_BATCH_URL,
            json={"result": [0, 1, 2]},
            status=200,
        )
        PolicyEvaluator().evaluate()

    expected_first = {
        (principal_fq_name, table)
        for principal_fq_name in principal_fq_names
        for table in tables[:3]
    }

    active_after_first = _active_results(database)
    active_keys_first = {
        (r.principal_fq_name, r.resource_fq_name) for r in active_after_first
    }
    assert active_keys_first == expected_first
    assert all(r.platform == "trino" for r in active_after_first)
    assert all(r.action == "FilterTables" for r in active_after_first)
    assert all(r.record_created_date is not None for r in active_after_first)
    assert all(r.bundle_e_tag == opa_bundle.e_tag for r in active_after_first)
    assert all(
        r.bundle_policy_hash == opa_bundle.policy_hash for r in active_after_first
    )

    # --- second run: OPA now allows only the first table ---
    with responses.RequestsMock() as rsps:
        rsps.add(
            responses.POST,
            OPA_BATCH_URL,
            json={"result": [0]},
            status=200,
        )
        PolicyEvaluator().evaluate()

    expected_second = {
        (principal_fq_name, tables[0]) for principal_fq_name in principal_fq_names
    }

    active_after_second = _active_results(database)
    active_keys_second = {
        (r.principal_fq_name, r.resource_fq_name) for r in active_after_second
    }
    assert active_keys_second == expected_second

    # the revoked grants are soft-deleted rather than removed, so the total row
    # count is unchanged from the first run
    all_rows = _all_results(database)
    assert len(all_rows) == len(expected_first)

    soft_deleted = [r for r in all_rows if not r.active]
    assert len(soft_deleted) == len(expected_first) - len(expected_second)
    # the soft-deleted rows are the tables that are no longer allowed
    assert {r.resource_fq_name for r in soft_deleted} == set(tables[1:3])


@mock.patch.object(PolicyEvaluatorConfig, "opa", "shared")
def test_evaluate_with_grouping_reads_rego_and_data_from_bundle(
    database: Database, tmp_path
) -> None:
    _generate_bundle(database, tmp_path)
    principal_fq_names, tables = _seed_facts(database)

    def allow_all(request):
        resources = json.loads(request.body)["input"]["action"]["filterResources"]
        return 200, {}, json.dumps({"result": list(range(len(resources)))})

    with responses.RequestsMock() as rsps:
        rsps.add_callback(responses.POST, OPA_BATCH_URL, callback=allow_all)
        with mock.patch.object(
            policy_evaluator_module, "collect_literals", wraps=collect_literals
        ) as literals:
            PolicyEvaluator().evaluate()

    # the bundle's rego was read, so its literals can split profiles
    assert any("FilterTables" in text for text in literals.call_args.args[0])
    assert {
        (r.principal_fq_name, r.resource_fq_name) for r in _active_results(database)
    } == {(principal, table) for principal in principal_fq_names for table in tables}


@pytest.mark.skipif(not mock_bundle.opa_installed(), reason="opa is not installed")
def test_private_opa_serves_the_evaluated_bundle(database: Database, tmp_path) -> None:
    # the repo's policy, as the unittest rego has no batch rule
    config = BundleGeneratorConfig().load()
    config.static_rego_file_path = "opa"
    with mock.patch.object(BundleGeneratorConfig, "load", return_value=config):
        opa_bundle = _generate_bundle(database, tmp_path)
    _seed_facts(database)
    # earlier tests' unchanged rows would keep their own bundle's e_tag
    with database.Session.begin() as session:
        session.query(PolicyEvaluatorResultDbo).delete()

    with mock.patch.object(
        policy_evaluator_module, "run_opa", wraps=policy_evaluator_module.run_opa
    ) as run_opa:
        PolicyEvaluator().evaluate()

    run_opa.assert_called_once_with(opa_bundle.bundle_path)
    results = _active_results(database)
    assert results
    assert {r.bundle_e_tag for r in results} == {opa_bundle.e_tag}


def _principal(attributes: list[str], groups: list[str] | None = None) -> dict:
    return {"attributes": attributes, "entitlements": [], "groups": groups or []}


def _evaluator(rule, group_profiles: bool = True) -> PolicyEvaluator:
    """An evaluator whose OPA is the python rule(user, (catalog, schema, table))."""
    evaluator = PolicyEvaluator()
    evaluator.config.batch_size = 3
    evaluator.config.max_workers = 4
    evaluator.config.special_users = ""
    evaluator.config.group_profiles = group_profiles
    evaluator.opa_client = Mock()
    evaluator.opa_client.filter_tables_batch.side_effect = (
        lambda username, tables, path: [
            index for index, table in enumerate(tables) if rule(username, table)
        ]
    )
    return evaluator


def _grants(
    evaluator: PolicyEvaluator, principals: dict, data_objects: dict, rego: str = ""
) -> set:
    return set(
        evaluator._evaluate_grants(
            principals=principals,
            data_objects=data_objects,
            rego_texts=[rego],
            fq_names={name: f"fq.{name}" for name in principals}
            | {"svc_admin": "fq.svc_admin"},
            tables=sorted(data_objects),
        )
    )


def test_collect_literals() -> None:
    rego = 'allowed_principals := {"svc_admin", "Ops"}\nallow if input.x == `Raw::Thing`\nallow if "Class::OPEN" in y'
    assert collect_literals([rego]) == {"svc_admin", "ops", "raw::thing", "class::open"}


def test_collect_literals_ignores_comments_and_unescapes_quotes() -> None:
    rego = "\n".join(
        [
            '# Don"t treat unmatched quotes or `backticks in comments as strings',
            '# allowed_principals := {"commented_ghost"}',
            'allowed_principals := {"svc_admin"} # inline "comment_literal"',
            'allow if input.tag == "A\\"B#1"',
        ]
    )
    assert collect_literals([rego]) == {"svc_admin", 'a"b#1'}


@mock.patch.object(PolicyEvaluatorConfig, "group_profiles", False)
@mock.patch.object(PolicyEvaluatorConfig, "opa", "shared")
def test_evaluate_excludes_deactivated_table_resources(
    database: Database, tmp_path
) -> None:
    _generate_bundle(database, tmp_path)
    _, active_tables = _seed_facts(database)
    target_table = active_tables[0]

    with database.Session.begin() as session:
        resource = (
            session.query(ResourceDbo)
            .filter_by(platform="trino", object_type="table", fq_name=target_table)
            .one()
        )
        resource.active = False

    seen_resources: list[dict] = []

    def capture_and_allow_none(request):
        seen_resources.extend(
            json.loads(request.body)["input"]["action"]["filterResources"]
        )
        return 200, {}, json.dumps({"result": []})

    try:
        with responses.RequestsMock() as rsps:
            rsps.add_callback(
                responses.POST, OPA_BATCH_URL, callback=capture_and_allow_none
            )
            PolicyEvaluator().evaluate()
    finally:
        with database.Session.begin() as session:
            resource = (
                session.query(ResourceDbo)
                .filter_by(platform="trino", object_type="table", fq_name=target_table)
                .one()
            )
            resource.active = True

    evaluated_table_names = {
        ".".join(
            [
                item["table"]["catalogName"],
                item["table"]["schemaName"],
                item["table"]["tableName"],
            ]
        )
        for item in seen_resources
    }
    assert target_table not in evaluated_table_names


def test_private_opa_context_restores_opa_client_endpoint_on_error() -> None:
    evaluator = PolicyEvaluator()
    evaluator.config.opa = "private"
    evaluator.opa_client.config.scheme = "https"
    evaluator.opa_client.config.hostname = "opa.internal"
    evaluator.opa_client.config.port = "8443"

    @mock.patch.object(policy_evaluator_module, "run_opa")
    def _exercise(mock_run_opa):
        mock_run_opa.return_value.__enter__.return_value = 54321
        with pytest.raises(RuntimeError, match="eval boom"):
            with evaluator._opa("/tmp/bundle.tar.gz"):
                assert (
                    evaluator.opa_client.config.scheme,
                    evaluator.opa_client.config.hostname,
                    evaluator.opa_client.config.port,
                ) == ("http", "127.0.0.1", "54321")
                raise RuntimeError("eval boom")

    _exercise()
    assert (
        evaluator.opa_client.config.scheme,
        evaluator.opa_client.config.hostname,
        evaluator.opa_client.config.port,
    ) == ("https", "opa.internal", "8443")


def test_load_bundle_normalizes_tar_paths_and_validates_platform(tmp_path) -> None:
    import io
    import tarfile

    bundle_file = tmp_path / "bundle.tar.gz"
    with tarfile.open(bundle_file, "w:gz") as tar:
        payload = json.dumps({"spark": {"principals": {}, "data_objects": {}}}).encode()
        info = tarfile.TarInfo(name="./data.json")
        info.size = len(payload)
        tar.addfile(info, io.BytesIO(payload))

    fake_bundle = OpaBundleDbo(
        platform="trino",
        e_tag="etag-test",
        bundle_directory=str(tmp_path),
        bundle_filename="bundle.tar.gz",
    )
    evaluator = PolicyEvaluator()
    evaluator.config.platform = "trino"
    with mock.patch.object(
        BundleService, "get_current_bundle_metadata", return_value=fake_bundle
    ):
        with pytest.raises(ValueError, match="no data object for platform 'trino'"):
            evaluator._load_bundle(session=Mock())
        evaluator.config.platform = "spark"
        loaded_bundle, platform_data, _ = evaluator._load_bundle(session=Mock())
        assert loaded_bundle is fake_bundle
        assert platform_data == {"principals": {}, "data_objects": {}}


def test_user_key_groups_and_splits() -> None:
    literals = {"auditor_x"}
    alice = _principal(["Area::N", "Use::A"], ["g1", "g2"])
    assert user_key("alice", alice, literals) == user_key("bob", alice, literals)
    # list order ignored
    reordered = _principal(["Use::A", "Area::N"], ["g2", "g1"])
    assert user_key("alice", alice, literals) == user_key("bob", reordered, literals)
    # split on a literal and on mixed case
    assert user_key("auditor_x", alice, literals) != user_key("bob", alice, literals)
    assert user_key("Carol", alice, literals) != user_key("bob", alice, literals)
    # split on data
    assert user_key("bob", _principal(["Area::S"]), literals) != user_key(
        "bob", alice, literals
    )


def test_table_key_groups_and_splits() -> None:
    literals = {"ops.core.heartbeat", "audit_log"}
    data_object = {"attributes": ["Area::N", "Class::OPEN"], "groups": []}
    reordered = {"attributes": ["Class::OPEN", "Area::N"], "groups": []}
    assert table_key("c.s.t1", data_object, literals) == table_key(
        "c.s.t2", reordered, literals
    )
    # full name literal, short name literal, mixed case
    assert table_key("ops.core.heartbeat", data_object, literals) != table_key(
        "ops.core.t2", data_object, literals
    )
    assert table_key("c.s.audit_log", data_object, literals) != table_key(
        "c.s.t2", data_object, literals
    )
    assert table_key("c.s.Mixed", data_object, literals) != table_key(
        "c.s.t2", data_object, literals
    )
    # catalog and schema always split
    assert table_key("c.s.t1", data_object, literals) != table_key(
        "c.other.t1", data_object, literals
    )
    assert table_key("c.s.t1", data_object, literals) != table_key(
        "other.s.t1", data_object, literals
    )


def test_group_picks_first_member_and_prefers_reordered_sample() -> None:
    items = {
        "c": ["x", "y"],
        "a": ["x", "y"],
        "b": ["x", "y"],
        "d": ["y", "x"],
        "e": ["z"],
    }
    profiles = group(items, lambda name, value: json.dumps(sorted(value)))
    assert profiles == [
        Profile(members=["a", "b", "c", "d"], sample="d"),
        Profile(members=["e"]),
    ]
    assert profiles[0].representative == "a"


ROLES = {
    "alice": _principal(["Area::N"], ["eng"]),
    "bob": _principal(["Area::N"], ["eng"]),
    "carol": _principal(["Area::S"], ["fin"]),
    "dave": _principal(["Area::N"], ["eng"]),
    "None": None,
}
OBJECTS = {
    f"c.s.t{i}": {"attributes": ["Area::N" if i % 2 else "Area::S"], "groups": []}
    for i in range(6)
}


def _by_area(user: str, table: tuple) -> bool:
    return ROLES[user]["attributes"][0] in OBJECTS[".".join(table)]["attributes"]


def test_grouped_grants_match_ungrouped_and_skip_none() -> None:
    grouped = _evaluator(_by_area)
    assert _grants(grouped, ROLES, OBJECTS) == _grants(
        _evaluator(_by_area, group_profiles=False), ROLES, OBJECTS
    )
    called_users = {
        call.kwargs["username"]
        for call in grouped.opa_client.filter_tables_batch.call_args_list
    }
    # representative + sample of the eng profile, and carol; None is dropped
    assert called_users == {"alice", "bob", "carol"}


def test_special_users_get_their_own_profile() -> None:
    evaluator = _evaluator(_by_area)
    evaluator.config.special_users = " dave ,unknown"
    _grants(evaluator, ROLES, OBJECTS)
    assert "dave" in {
        call.kwargs["username"]
        for call in evaluator.opa_client.filter_tables_batch.call_args_list
    }


def test_principal_without_groups_list_fails() -> None:
    with pytest.raises(ValueError, match="groups"):
        _grants(_evaluator(_by_area), {"alice": {"attributes": []}}, OBJECTS)


@pytest.mark.parametrize(
    "rule",
    [
        pytest.param(lambda user, table: user == "bob", id="user name"),
        pytest.param(lambda user, table: table[2] == "t3", id="table name"),
        pytest.param(
            lambda user, table: ROLES_ORDERED[user]["groups"][0] == "eng",
            id="list order",
        ),
    ],
)
def test_self_check_fails_when_rule_depends_on_what_grouping_ignores(rule) -> None:
    with pytest.raises(SelfCheckError, match="Self-check failed"):
        _grants(_evaluator(rule), ROLES_ORDERED, OBJECTS)


# bob shares alice's profile with his groups reversed, so a first-group rule tells them apart
ROLES_ORDERED = {
    "alice": _principal(["Area::N"], ["eng", "ops"]),
    "bob": _principal(["Area::N"], ["ops", "eng"]),
}


@pytest.mark.skipif(not mock_bundle.opa_installed(), reason="opa is not installed")
def test_grouped_output_identical_to_ungrouped_on_real_opa(tmp_path) -> None:
    data = mock_bundle.generate(
        str(tmp_path),
        unique_users=12,
        shared_user_combinations=4,
        shared_users=16,
        unique_tables=10,
        shared_table_combinations=6,
        shared_tables=30,
    )
    with mock_bundle.run_opa(str(tmp_path)) as port:
        outputs = []
        for group_profiles in (False, True):
            evaluator = PolicyEvaluator()
            evaluator.opa_client.config.hostname = "127.0.0.1"
            evaluator.opa_client.config.port = str(port)
            evaluator.opa_client.config.timeout_seconds = "10"
            evaluator.config.special_users = ""
            evaluator.config.group_profiles = group_profiles
            grants = _grants(
                evaluator,
                data["trino"]["principals"],
                data["trino"]["data_objects"],
                mock_bundle.POLICY,
            )
            outputs.append(json.dumps(sorted(grants)))
    assert outputs[0] == outputs[1]


@pytest.mark.skipif(not mock_bundle.opa_installed(), reason="opa is not installed")
def test_private_opa_keeps_answering_past_a_pipe_buffer_of_logs(tmp_path) -> None:
    # OPA logs every request; an unread stderr pipe used to fill after a few hundred and hang it
    mock_bundle.generate(
        str(tmp_path),
        unique_users=2,
        shared_user_combinations=1,
        shared_users=2,
        unique_tables=2,
        shared_table_combinations=1,
        shared_tables=2,
    )
    with policy_evaluator_module.run_opa(str(tmp_path)) as port:
        for _ in range(1000):
            assert requests.post(
                f"http://127.0.0.1:{port}/v1/data", json={}, timeout=5
            ).ok
