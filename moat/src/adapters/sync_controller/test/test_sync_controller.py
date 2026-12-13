from unittest.mock import Mock, patch

import pytest
from adapters.adapter_factory import AdapterFactory
from adapters.models import AccessState, ChangeType, ColumnMode, Grant, Membership
from adapters.sync_controller import SyncController, SyncControllerConfig


def _adapter(column_mode=ColumnMode.GRANT, target_columns=None):
    adapter = Mock()
    adapter.ADAPTER_NAME = "fake"
    adapter.COLUMN_MODE = column_mode
    adapter.get_resource_columns.return_value = target_columns
    return adapter


def _desired(adapter, grants, columns, principals=None, targets=None):
    return SyncController._desired_state(
        adapter=adapter,
        role_prefix="moat_",
        target_principals=targets or {"alice", "bob"},
        active_principals=principals or [("user/alice", "alice"), ("user/bob", "bob")],
        grants=grants,
        column_resources=columns,
    )


def test_desired_state_groups_identical_entitlements():
    adapter = _adapter()
    state = _desired(
        adapter,
        [
            ("user/alice", "c.s.t", "FilterTables"),
            ("user/bob", "c.s.t", "FilterTables"),
        ],
        [],
    )
    assert len(state.roles) == 1
    assert state.memberships == {
        Membership(next(iter(state.roles)), "alice"),
        Membership(next(iter(state.roles)), "bob"),
    }
    assert all(len(role) <= 63 for role in state.roles)


def test_column_grants_withhold_unallowed_columns_and_include_new_target_columns():
    adapter = _adapter(target_columns={"id", "secret", "new_column"})
    state = _desired(
        adapter,
        [
            ("user/alice", "c.s.t", "FilterTables"),
            ("user/bob", "c.s.t", "FilterTables"),
            ("user/alice", "c.s.t.id", "SelectFromColumns"),
        ],
        ["c.s.t.id", "c.s.t.secret"],
    )
    grants_by_principal: dict[str, Grant] = {}
    for membership in state.memberships:
        grants_by_principal[membership.principal] = next(
            grant for grant in state.grants if grant.role == membership.role
        )
    assert grants_by_principal["alice"].columns == frozenset({"id", "new_column"})
    assert grants_by_principal["bob"].columns == frozenset({"new_column"})


def test_missing_column_decisions_fail_closed():
    adapter = _adapter(target_columns={"id", "secret"})
    state = _desired(
        adapter,
        [("user/alice", "c.s.t", "FilterTables")],
        ["c.s.t.id", "c.s.t.secret"],
    )
    assert not state.roles
    adapter.get_resource_columns.assert_called_once_with("c.s.t")


def test_adapter_without_column_grants_withholds_table():
    adapter = _adapter(ColumnMode.NONE)
    state = _desired(
        adapter,
        [("user/alice", "c.s.t", "FilterTables")],
        ["c.s.t.secret"],
    )
    assert not state.grants
    assert not state.memberships


def test_missing_target_table_and_unknown_principal_are_skipped():
    adapter = _adapter(target_columns=None)
    state = _desired(
        adapter,
        [
            ("user/alice", "c.s.t", "FilterTables"),
            ("user/unknown", "c.s.other", "FilterTables"),
        ],
        ["c.s.t.secret"],
        principals=[("user/alice", "alice")],
        targets={"alice"},
    )
    assert not state.roles


def test_role_prefix_must_fit_target_identifier_limit():
    with pytest.raises(ValueError, match="at most 31"):
        SyncController._validate_role_prefix("x" * 32)
    with pytest.raises(ValueError, match="lowercase"):
        SyncController._validate_role_prefix("Moat_")


def test_diff_orders_additions_before_removals_and_ignores_foreign_state():
    old_role, new_role = "moat_old", "moat_new"
    old_grant = Grant(old_role, "SELECT", "c.s.old")
    new_grant = Grant(new_role, "SELECT", "c.s.new")
    current = AccessState(
        {old_role, "admin"},
        {Membership(old_role, "alice"), Membership("admin", "bob")},
        {old_grant, Grant("admin", "SELECT", "c.s.secret")},
    )
    desired = AccessState(
        {new_role},
        {Membership(new_role, "alice")},
        {new_grant},
    )
    changes = SyncController._diff(current, desired, "moat_")
    assert [change.change_type for change in changes] == [
        ChangeType.CREATE_ROLE,
        ChangeType.GRANT,
        ChangeType.ADD_MEMBERSHIP,
        ChangeType.REMOVE_MEMBERSHIP,
        ChangeType.REVOKE,
        ChangeType.DROP_ROLE,
    ]
    assert all(change.role != "admin" for change in changes)


def test_diff_replaces_changed_grant_as_single_change_and_is_idempotent():
    role = "moat_read"
    previous = Grant(role, "SELECT", "c.s.t", {"id", "name"})
    desired_grant = Grant(role, "SELECT", "c.s.t", {"id"})
    current = AccessState({role}, set(), {previous})
    desired = AccessState({role}, set(), {desired_grant})
    changes = SyncController._diff(current, desired, "moat_")
    assert len(changes) == 1
    assert changes[0].change_type == ChangeType.REPLACE_GRANT
    assert changes[0].previous_grant == previous
    assert SyncController._diff(desired, desired, "moat_") == []


class FakeSession:
    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def query(self, *_):
        query = Mock()
        query.filter.return_value = query
        query.order_by.return_value = query
        query.all.return_value = [("user/alice", "alice")]
        return query


class FakeDatabase:
    def Session(self):
        return FakeSession()


class FakeAdapter:
    ADAPTER_NAME = "fake"
    COLUMN_MODE = ColumnMode.GRANT

    def __init__(self):
        self.apply = Mock()
        self.close = Mock()

    def connect(self):
        pass

    def get_principals(self):
        return {"alice"}

    def get_state(self, role_prefix):
        return AccessState()


def _configured_sync(adapter, dry_run):
    config = SyncControllerConfig()
    config.type = "fake"
    config.role_prefix = "moat_"
    config.dry_run = dry_run
    patches = [
        patch.object(SyncControllerConfig, "load_by_platform", return_value=config),
        patch(
            "adapters.sync_controller.src.sync_controller.AdapterFactory.create_by_name",
            return_value=adapter,
        ),
        patch(
            "adapters.sync_controller.src.sync_controller.PolicyEvaluatorResultRepository.get_active_grants_by_platform",
            return_value=iter([("user/alice", "c.s.t", "FilterTables")]),
        ),
        patch(
            "adapters.sync_controller.src.sync_controller.ResourceRepository.get_active_fq_names_by_platform_and_object_type",
            return_value=[],
        ),
    ]
    for item in patches:
        item.start()
    return patches


def test_sync_dry_run_never_applies_changes():
    adapter = FakeAdapter()
    patches = _configured_sync(adapter, True)
    try:
        event_logger = Mock()
        summary = SyncController(FakeDatabase(), event_logger).sync("sales")
        assert "planned" in summary
        AdapterFactory.create_by_name.assert_called_once_with(
            adapter_name="fake", platform="sales"
        )
        adapter.apply.assert_not_called()
        adapter.close.assert_called_once_with()
        event_logger.log_event.assert_called()
    finally:
        for item in reversed(patches):
            item.stop()


def test_sync_apply_failure_is_reported_and_propagated():
    adapter = FakeAdapter()
    adapter.apply.side_effect = RuntimeError("write failed")
    patches = _configured_sync(adapter, False)
    try:
        event_logger = Mock()
        with pytest.raises(RuntimeError, match="write failed"):
            SyncController(FakeDatabase(), event_logger).sync("sales")
        event_logger.log_event.assert_any_call(
            asset="access_sync",
            action="failure",
            log="write failed",
            context={"platform": "sales"},
        )
        adapter.close.assert_called_once_with()
    finally:
        for item in reversed(patches):
            item.stop()


def test_sync_requires_adapter_type_in_sync_controller_config():
    config = SyncControllerConfig()
    with patch.object(SyncControllerConfig, "load_by_platform", return_value=config):
        with pytest.raises(
            ValueError,
            match=r"sync_controller\.sales\.type must name an installed adapter",
        ):
            SyncController().sync("sales")
