from dataclasses import dataclass, field
from enum import Enum


class ColumnMode(str, Enum):
    GRANT = "grant"
    NONE = "none"


@dataclass(frozen=True, order=True)
class Grant:
    role: str
    privilege: str
    resource: str
    columns: frozenset[str] | None = None

    def __post_init__(self) -> None:
        if self.columns is not None and not isinstance(self.columns, frozenset):
            object.__setattr__(self, "columns", frozenset(self.columns))


@dataclass(frozen=True, order=True)
class Membership:
    role: str
    principal: str


@dataclass(frozen=True)
class AccessState:
    roles: frozenset[str] = field(default_factory=frozenset)
    memberships: frozenset[Membership] = field(default_factory=frozenset)
    grants: frozenset[Grant] = field(default_factory=frozenset)

    def __post_init__(self) -> None:
        object.__setattr__(self, "roles", frozenset(self.roles))
        object.__setattr__(self, "memberships", frozenset(self.memberships))
        object.__setattr__(self, "grants", frozenset(self.grants))


class ChangeType(str, Enum):
    CREATE_ROLE = "create_role"
    GRANT = "grant"
    ADD_MEMBERSHIP = "add_membership"
    REMOVE_MEMBERSHIP = "remove_membership"
    REVOKE = "revoke"
    DROP_ROLE = "drop_role"
    REPLACE_GRANT = "replace_grant"


@dataclass(frozen=True)
class Change:
    change_type: ChangeType
    role: str
    grant: Grant | None = None
    previous_grant: Grant | None = None
    principal: str | None = None
