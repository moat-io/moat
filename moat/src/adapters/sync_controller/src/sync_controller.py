import hashlib
import json
import re
from collections.abc import Iterable

from adapters.adapter_factory import AdapterFactory
from adapters.models import (
    AccessState,
    Change,
    ChangeType,
    ColumnMode,
    Grant,
    Membership,
)
from app_logger import Logger, get_logger
from database import Database
from events import EventLogger
from models import PrincipalDbo
from repositories import PolicyEvaluatorResultRepository, ResourceRepository

from .sync_controller_config import SyncControllerConfig

logger: Logger = get_logger("adapters.sync_controller")
TABLE_ACTION: str = "FilterTables"
COLUMN_ACTION: str = "SelectFromColumns"
READ_PRIVILEGE: str = "SELECT"
MAX_ROLE_NAME_LENGTH: int = 63
ROLE_HASH_LENGTH: int = 32
Entitlement = tuple[str, str, frozenset[str] | None]


class SyncController:
    def __init__(
        self,
        database: Database | None = None,
        event_logger: EventLogger | None = None,
    ) -> None:
        self.database: Database | None = database
        self.event_logger: EventLogger = event_logger or EventLogger()

    @staticmethod
    def _validate_role_prefix(role_prefix: str) -> None:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", role_prefix):
            raise ValueError(
                "adapter role_prefix must start with a lowercase letter and contain "
                "only lowercase letters, digits, or underscores"
            )
        if len(role_prefix) + ROLE_HASH_LENGTH > MAX_ROLE_NAME_LENGTH:
            raise ValueError(
                f"adapter role_prefix must be at most "
                f"{MAX_ROLE_NAME_LENGTH - ROLE_HASH_LENGTH} characters"
            )

    @staticmethod
    def _table_and_column(fq_name: str) -> tuple[str, str] | None:
        parts: list[str] = fq_name.split(".")
        if len(parts) != 4:
            return None
        return ".".join(parts[:3]), parts[3]

    @staticmethod
    def _role_id(role_prefix: str, entitlements: frozenset[Entitlement]) -> str:
        normalized = sorted(
            (
                privilege,
                resource,
                sorted(columns) if columns is not None else None,
            )
            for privilege, resource, columns in entitlements
        )
        signature = json.dumps(normalized, separators=(",", ":"), ensure_ascii=True)
        digest = hashlib.sha256(signature.encode()).hexdigest()[:ROLE_HASH_LENGTH]
        return f"{role_prefix}{digest}"

    def sync(self, platform: str, dry_run: bool | None = None) -> str:
        config: SyncControllerConfig = SyncControllerConfig.load_by_platform(platform)
        if not config.type:
            raise ValueError(
                f"sync_controller.{platform}.type must name an installed adapter"
            )
        self._validate_role_prefix(config.role_prefix)
        adapter = AdapterFactory.create_by_name(
            adapter_name=config.type, platform=platform
        )
        is_dry_run: bool = config.dry_run if dry_run is None else dry_run

        database: Database = self.database or Database()
        if self.database is None:
            database.connect()

        connected: bool = False
        try:
            adapter.connect()
            connected = True
            target_principals = adapter.get_principals()
            current: AccessState = adapter.get_state(config.role_prefix)
            with database.Session() as session:
                grants = PolicyEvaluatorResultRepository.get_active_grants_by_platform(
                    session=session, platform=platform
                )
                active_principals = (
                    session.query(PrincipalDbo.fq_name, PrincipalDbo.user_name)
                    .filter(PrincipalDbo.active == True)
                    .order_by(PrincipalDbo.fq_name)
                    .all()
                )
                column_resources = (
                    ResourceRepository.get_active_fq_names_by_platform_and_object_type(
                        session=session, platform=platform, object_type="column"
                    )
                )
                desired = self._desired_state(
                    adapter=adapter,
                    role_prefix=config.role_prefix,
                    target_principals=target_principals,
                    active_principals=active_principals,
                    grants=grants,
                    column_resources=column_resources,
                )
            changes: list[Change] = self._diff(
                current=current, desired=desired, role_prefix=config.role_prefix
            )
            summary = f"{platform}: {len(changes)} access changes" + (
                " planned" if is_dry_run else " applied"
            )
            if changes and not is_dry_run:
                adapter.apply(changes)
            self._log_changes(platform=platform, changes=changes, dry_run=is_dry_run)
            logger.info(summary)
            return summary
        except Exception as error:
            self.event_logger.log_event(
                asset="access_sync",
                action="failure",
                log=str(error),
                context={"platform": platform},
            )
            raise
        finally:
            if connected:
                adapter.close()

    @staticmethod
    def _desired_state(
        adapter,
        role_prefix: str,
        target_principals: set[str],
        active_principals: list[tuple[str, str]],
        grants: Iterable[tuple[str, str, str]],
        column_resources: list[str],
    ) -> AccessState:
        fq_to_user: dict[str, str] = {}
        user_to_fq: dict[str, str] = {}
        for principal_fq_name, user_name in active_principals:
            previous_fq_name: str | None = user_to_fq.get(user_name)
            if previous_fq_name and previous_fq_name != principal_fq_name:
                raise ValueError(
                    f"Active principals {previous_fq_name!r} and "
                    f"{principal_fq_name!r} share user_name {user_name!r}"
                )
            fq_to_user[principal_fq_name] = user_name
            user_to_fq[user_name] = principal_fq_name

        table_grants: dict[str, set[str]] = {}
        allowed_columns: dict[str, set[str]] = {}
        for principal_fq_name, resource, action in grants:
            if action == TABLE_ACTION:
                table_grants.setdefault(principal_fq_name, set()).add(resource)
            elif action == COLUMN_ACTION:
                allowed_columns.setdefault(principal_fq_name, set()).add(resource)

        columns_by_table: dict[str, set[str]] = {}
        for fq_name in column_resources:
            table_and_column = SyncController._table_and_column(fq_name)
            if table_and_column is not None:
                table, column = table_and_column
                columns_by_table.setdefault(table, set()).add(column)

        target_columns_by_table: dict[str, set[str] | None] = {}
        entitlements_by_user: dict[str, frozenset[Entitlement]] = {}
        for principal_fq_name, tables in table_grants.items():
            user_name: str | None = fq_to_user.get(principal_fq_name)
            if user_name is None or user_name not in target_principals:
                continue

            entitlements: set[Entitlement] = set()
            for table in tables:
                ingested_columns: set[str] = columns_by_table.get(table, set())
                if not ingested_columns:
                    entitlements.add((READ_PRIVILEGE, table, None))
                    continue

                allowed_for_principal = allowed_columns.get(principal_fq_name, set())
                allowed_names = {
                    column
                    for column in ingested_columns
                    if f"{table}.{column}" in allowed_for_principal
                }
                withheld_columns = ingested_columns - allowed_names
                if not withheld_columns:
                    entitlements.add((READ_PRIVILEGE, table, None))
                    continue

                if adapter.COLUMN_MODE == ColumnMode.NONE:
                    continue
                if adapter.COLUMN_MODE != ColumnMode.GRANT:
                    raise ValueError(
                        f"Adapter {adapter.ADAPTER_NAME!r} has unsupported column mode "
                        f"{adapter.COLUMN_MODE!r}"
                    )

                if table not in target_columns_by_table:
                    target_columns_by_table[table] = adapter.get_resource_columns(table)
                target_columns = target_columns_by_table[table]
                if target_columns is None:
                    logger.warning(
                        f"Skipping grant for {table!r}: table is absent from target"
                    )
                    continue
                permitted_columns = target_columns - withheld_columns
                if permitted_columns:
                    entitlements.add(
                        (
                            READ_PRIVILEGE,
                            table,
                            (
                                frozenset(permitted_columns)
                                if permitted_columns != target_columns
                                else None
                            ),
                        )
                    )

            if entitlements:
                entitlements_by_user[user_name] = frozenset(entitlements)

        roles_by_entitlement: dict[frozenset[Entitlement], str] = {}
        memberships: set[Membership] = set()
        desired_grants: set[Grant] = set()
        for user_name, user_entitlements in entitlements_by_user.items():
            entitlement_key: frozenset[Entitlement] = frozenset(user_entitlements)
            role: str = roles_by_entitlement.setdefault(
                entitlement_key,
                SyncController._role_id(role_prefix, entitlement_key),
            )
            memberships.add(Membership(role=role, principal=user_name))
            desired_grants.update(
                Grant(
                    role=role,
                    privilege=privilege,
                    resource=resource,
                    columns=columns,
                )
                for privilege, resource, columns in entitlement_key
            )

        return AccessState(
            roles=frozenset(roles_by_entitlement.values()),
            memberships=frozenset(memberships),
            grants=frozenset(desired_grants),
        )

    @staticmethod
    def _owned_state(state: AccessState, role_prefix: str) -> AccessState:
        roles = {role for role in state.roles if role.startswith(role_prefix)}
        memberships = {
            membership
            for membership in state.memberships
            if membership.role.startswith(role_prefix)
        }
        grants = {grant for grant in state.grants if grant.role.startswith(role_prefix)}
        return AccessState(frozenset(roles), frozenset(memberships), frozenset(grants))

    @staticmethod
    def _diff(
        current: AccessState, desired: AccessState, role_prefix: str
    ) -> list[Change]:
        current = SyncController._owned_state(current, role_prefix)
        desired = SyncController._owned_state(desired, role_prefix)
        changes: list[Change] = []

        for role in sorted(desired.roles - current.roles):
            changes.append(Change(ChangeType.CREATE_ROLE, role))

        def keyed_grants(state: AccessState) -> dict[tuple[str, str, str], Grant]:
            keyed: dict[tuple[str, str, str], Grant] = {}
            for grant in state.grants:
                key = (grant.role, grant.privilege, grant.resource)
                if key in keyed:
                    raise ValueError(f"Multiple grants for {key!r} in adapter state")
                keyed[key] = grant
            return keyed

        current_grants = keyed_grants(current)
        desired_grants = keyed_grants(desired)
        for key in sorted(desired_grants):
            grant = desired_grants[key]
            previous = current_grants.get(key)
            if previous is None:
                changes.append(Change(ChangeType.GRANT, grant.role, grant=grant))
            elif previous != grant:
                changes.append(
                    Change(
                        ChangeType.REPLACE_GRANT,
                        grant.role,
                        grant=grant,
                        previous_grant=previous,
                    )
                )

        for membership in sorted(desired.memberships - current.memberships):
            changes.append(
                Change(
                    ChangeType.ADD_MEMBERSHIP,
                    membership.role,
                    principal=membership.principal,
                )
            )

        for membership in sorted(current.memberships - desired.memberships):
            changes.append(
                Change(
                    ChangeType.REMOVE_MEMBERSHIP,
                    membership.role,
                    principal=membership.principal,
                )
            )

        for key in sorted(current_grants.keys() - desired_grants.keys()):
            grant = current_grants[key]
            changes.append(Change(ChangeType.REVOKE, grant.role, grant=grant))

        for role in sorted(current.roles - desired.roles):
            changes.append(Change(ChangeType.DROP_ROLE, role))
        return changes

    def _log_changes(self, platform: str, changes: list[Change], dry_run: bool) -> None:
        for change in changes:
            context = {
                "platform": platform,
                "role": change.role,
                "change_type": change.change_type.value,
            }
            self.event_logger.log_event(
                asset="access_sync",
                action="dry_run" if dry_run else change.change_type.value,
                log=str(change),
                context=context,
            )
        if not changes:
            self.event_logger.log_event(
                asset="access_sync",
                action="complete",
                log="No access changes required",
                context={"platform": platform},
            )
