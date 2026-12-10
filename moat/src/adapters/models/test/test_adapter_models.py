from adapters.models import (
    AccessState,
    Change,
    ChangeType,
    ColumnMode,
    Grant,
    Membership,
)


def test_grant_columns_are_immutable_and_hashable():
    grant = Grant("moat_read", "SELECT", "c.s.t", {"id", "name"})
    assert grant.columns == frozenset({"id", "name"})
    assert grant in {grant}
    assert ColumnMode.GRANT.value == "grant"


def test_access_state_normalizes_collections():
    membership = Membership("moat_read", "alice")
    grant = Grant("moat_read", "SELECT", "c.s.t")
    state = AccessState({"moat_read"}, {membership}, {grant})
    assert state == AccessState(frozenset({"moat_read"}), {membership}, {grant})
    assert (
        Change(ChangeType.GRANT, "moat_read", grant=grant).change_type.value == "grant"
    )
