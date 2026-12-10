from adapters.adapter_base import AdapterBase
from adapters.models import Change, ChangeType, ColumnMode, Grant, Membership


def assert_adapter_contract(
    adapter: AdapterBase,
    role_prefix: str,
    principal: str,
    resource: str,
    privilege: str = "SELECT",
    columns: frozenset[str] | None = None,
) -> None:
    """Exercise read/apply/idempotence for an adapter against a disposable target."""
    assert adapter.ADAPTER_NAME
    assert adapter.CONTRACT_VERSION == 1
    assert adapter.COLUMN_MODE in (ColumnMode.GRANT, ColumnMode.NONE)
    assert principal in adapter.get_principals()

    role = f"{role_prefix}contract_test"
    grant = Grant(role, privilege, resource, columns)
    membership = Membership(role, principal)
    before = adapter.get_state(role_prefix)
    assert role not in before.roles

    changes = [
        Change(ChangeType.CREATE_ROLE, role),
        Change(ChangeType.GRANT, role, grant=grant),
        Change(ChangeType.ADD_MEMBERSHIP, role, principal=principal),
    ]
    try:
        adapter.apply(changes)
        first = adapter.get_state(role_prefix)
        assert role in first.roles
        assert grant in first.grants
        assert membership in first.memberships

        adapter.apply(changes)
        second = adapter.get_state(role_prefix)
        assert first == second
    finally:
        adapter.apply(
            [
                Change(ChangeType.REMOVE_MEMBERSHIP, role, principal=principal),
                Change(ChangeType.REVOKE, role, grant=grant),
                Change(ChangeType.DROP_ROLE, role),
            ]
        )
