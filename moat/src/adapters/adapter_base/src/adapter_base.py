from adapters.models import AccessState, Change, ColumnMode


class AdapterBase:
    """Contract implemented by outbound access-control adapters."""

    ADAPTER_NAME: str = ""
    CONTRACT_VERSION: int = 1
    COLUMN_MODE: ColumnMode = ColumnMode.NONE

    def __init__(self, platform: str, config=None) -> None:
        self.platform: str = platform
        self.config = config

    def connect(self) -> None:
        """Open target-system resources before a sync."""

    def close(self) -> None:
        """Release target-system resources after a sync."""

    def get_principals(self) -> set[str]:
        """Return target principal names that Moat may make role members."""
        raise NotImplementedError

    def get_resource_columns(self, resource: str) -> set[str] | None:
        """Return target columns, or None when the table does not exist."""
        raise NotImplementedError

    def get_state(self, role_prefix: str) -> AccessState:
        """Read only Moat-owned roles and their memberships and grants."""
        raise NotImplementedError

    def apply(self, changes: list[Change]) -> None:
        """Apply the ordered changes; replacements should be atomic where possible."""
        raise NotImplementedError
