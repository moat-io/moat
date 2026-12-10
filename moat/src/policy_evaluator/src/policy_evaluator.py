import contextlib
import json
import os
import re
import tarfile
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable, Iterator, Tuple

from app_logger import Logger, get_logger
from database import Database
from models import OpaBundleDbo
from repositories import (
    PolicyEvaluatorResultRepository,
    PrincipalRepository,
    ResourceRepository,
)
from services.bundle import BundleService

from opa import OpaClient

from .local_opa import run_opa
from .policy_evaluator_config import PolicyEvaluatorConfig

logger: Logger = get_logger("policy_evaluator")

# FilterTables is a table level Trino operation, so only table resources are evaluated
TABLE_OBJECT_TYPE: str = "table"
FILTER_TABLES_ACTION: str = "FilterTables"
COLUMN_ACCESS_ACTION: str = "SelectFromColumns"
MAX_SELF_CHECK_EXAMPLES: int = 10

_REGO_TOKEN_PATTERN = re.compile(r'"((?:[^"\\]|\\.)*)"|`([^`]*)`|#[^\n]*')


class SelfCheckError(Exception):
    """A sampled profile member got a different decision from its representative."""


@dataclass
class Profile:
    """Members that should get identical decisions; one representative and one sample are evaluated."""

    members: list[str]
    sample: str | None = None

    @property
    def representative(self) -> str:
        return self.members[0]


def _unescape_rego_quoted(quoted: str) -> str:
    try:
        return json.loads(f'"{quoted}"')
    except json.JSONDecodeError:
        return quoted


def collect_literals(rego_texts: list[str]) -> set[str]:
    """Every quoted or raw string in the policy (ignoring `#` comments), lowercased."""
    literals: set[str] = set()
    for text in rego_texts:
        for match in _REGO_TOKEN_PATTERN.finditer(text):
            quoted, raw = match.group(1), match.group(2)
            if quoted:
                literals.add(_unescape_rego_quoted(quoted).lower())
            elif raw:
                literals.add(raw.lower())
    return literals


def canonical(value):
    """The value with every list sorted, so list order never splits a profile."""
    if isinstance(value, dict):
        return {key: canonical(item) for key, item in value.items()}
    if isinstance(value, list):
        return sorted(
            (canonical(item) for item in value),
            key=lambda item: json.dumps(item, sort_keys=True),
        )
    return value


def _named(name: str, literals: set[str]) -> bool:
    # a name the policy mentions, or one whose case could matter, can't share a profile
    return name.lower() in literals or name != name.lower()


def user_key(name: str, principal: dict, literals: set[str]) -> str:
    return json.dumps(
        [name if _named(name, literals) else None, canonical(principal)], sort_keys=True
    )


def table_key(fq_name: str, data_object: dict | None, literals: set[str]) -> str:
    catalog, schema, table = fq_name.split(".")
    named: bool = _named(fq_name, literals) or table.lower() in literals
    return json.dumps(
        [fq_name if named else None, catalog, schema, canonical(data_object)],
        sort_keys=True,
    )


def group(items: dict[str, object], key: Callable[[str, object], str]) -> list[Profile]:
    """
    Profiles of items with equal keys. The first member in sorted order represents the
    profile; the self-check sample prefers a member whose lists are ordered differently.
    """
    members_by_key: dict[str, list[str]] = {}
    for name in sorted(items):
        members_by_key.setdefault(key(name, items[name]), []).append(name)

    profiles: list[Profile] = []
    for members in members_by_key.values():
        sample: str | None = None
        if len(members) > 1:
            representative = items[members[0]]
            sample = next(
                (member for member in members[1:] if items[member] != representative),
                members[1],
            )
        profiles.append(Profile(members=members, sample=sample))
    return profiles


class PolicyEvaluator:
    """
    Materialises the result of policy evaluation: for every principal, the list
    of resources they are allowed to access according to OPA.

    It is CLI driven, probably in a k8s cronjob, and is responsible for:
    * reading the principals, data objects and rego from the current OPA bundle
      for the platform, so the evaluation sees exactly what OPA sees; the tables
      and the user_name -> fq_name mapping come from the DB
    * grouping users and tables into profiles whose members OPA cannot tell
      apart: same data with lists sorted, and no name the policy mentions or
      whose case differs. Configured special users always get their own profile
    * evaluating each profile's representative plus one sampled member, users
      against tables, via OPA's batch endpoint with up to max_workers requests
      in flight; any sample that disagrees with its representative fails the
      run before anything is written
    * expanding representative results to every member and merging the allowed
      (principal, resource) pairs into policy_evaluator_results, where changed
      rows get a fresh date and revoked rows are soft-deleted
    """

    def __init__(self) -> None:
        self.config: PolicyEvaluatorConfig = PolicyEvaluatorConfig().load()
        self.opa_client: OpaClient = OpaClient()

    @staticmethod
    def _get_database() -> Database:
        database: Database = Database()
        database.connect()
        return database

    @staticmethod
    def _chunk(items: list, batch_size: int) -> Iterator[list]:
        if batch_size <= 0:
            raise ValueError(
                f"policy_evaluator.batch_size must be > 0, got {batch_size}"
            )
        for start in range(0, len(items), batch_size):
            yield items[start : start + batch_size]

    @staticmethod
    def _split_fq_name(fq_name: str) -> Tuple[str, str, str] | None:
        """A table fq_name is 'catalog.schema.table'; anything else is skipped."""
        parts: list[str] = fq_name.split(".")
        if len(parts) != 3:
            return None
        return parts[0], parts[1], parts[2]

    def evaluate(self) -> str:
        """Evaluates and merges the results; returns a summary naming the evaluated bundle."""
        if self.config.batch_size <= 0:
            raise ValueError(
                f"policy_evaluator.batch_size must be > 0, got {self.config.batch_size}"
            )
        if self.config.max_workers <= 0:
            raise ValueError(
                f"policy_evaluator.max_workers must be > 0, got {self.config.max_workers}"
            )
        logger.info(
            f"Starting policy evaluation for platform '{self.config.platform}' "
            f"with batch size {self.config.batch_size}"
        )
        database: Database = self._get_database()

        # Read metadata in a short transaction so no DB connection sits idle-in-transaction
        # while starting OPA and evaluating batch HTTP requests.
        with database.Session.begin() as session:
            opa_bundle, platform_data, rego_texts = self._load_bundle(session=session)
            bundle_path: str = opa_bundle.bundle_path
            bundle_e_tag: str = opa_bundle.e_tag
            bundle_policy_hash: str = opa_bundle.policy_hash
            fq_names: dict[str, str] = PrincipalRepository.get_fq_names_by_user_name(
                session=session
            )
            active_table_names: list[str] = (
                ResourceRepository.get_active_fq_names_by_platform_and_object_type(
                    session=session,
                    platform=self.config.platform,
                    object_type=TABLE_OBJECT_TYPE,
                )
            )
            tables: list[str] = [
                fq_name
                for fq_name in active_table_names
                if self._split_fq_name(fq_name) is not None
            ]
            session.expunge(opa_bundle)

        logger.info(f"Evaluating against bundle '{bundle_e_tag}'")

        with self._opa(bundle_path):
            grants: list[Tuple[str, str]] = self._evaluate_grants(
                principals=platform_data.get("principals") or {},
                data_objects=platform_data.get("data_objects") or {},
                rego_texts=rego_texts,
                fq_names=fq_names,
                tables=tables,
            )
            column_grants: list[Tuple[str, str]] = (
                self._evaluate_column_grants(
                    principals=platform_data.get("principals") or {},
                    data_objects=platform_data.get("data_objects") or {},
                    rego_texts=rego_texts,
                    fq_names=fq_names,
                    table_grants=grants,
                )
                if self.config.evaluate_columns
                else []
            )

        started: float = time.monotonic()
        bundle_ref = OpaBundleDbo(e_tag=bundle_e_tag, policy_hash=bundle_policy_hash)
        with database.Session.begin() as session:
            counts = PolicyEvaluatorResultRepository.merge_results(
                session=session,
                platform=self.config.platform,
                action=FILTER_TABLES_ACTION,
                grants=grants,
                opa_bundle=bundle_ref,
            )
            column_counts = PolicyEvaluatorResultRepository.merge_results(
                session=session,
                platform=self.config.platform,
                action=COLUMN_ACCESS_ACTION,
                grants=column_grants,
                opa_bundle=bundle_ref,
            )

        summary: str = (
            f"bundle {bundle_e_tag}: {len(grants)} table grants and "
            f"{len(column_grants)} column grants "
            f"(table inserted={counts.inserted}, reactivated={counts.reactivated}, "
            f"deactivated={counts.deactivated}; column inserted={column_counts.inserted}, "
            f"reactivated={column_counts.reactivated}, deactivated={column_counts.deactivated})"
        )
        logger.info(
            f"Policy evaluation complete for {summary}, merged in {time.monotonic() - started:.1f}s"
        )
        return summary

    @contextlib.contextmanager
    def _opa(self, bundle_path: str) -> Iterator[None]:
        """
        private: query a local OPA serving exactly this bundle, so the results match the bundle
        recorded on them and the OPA serving Trino takes none of the load. shared: query opa_client.*
        """
        if self.config.opa == "shared":
            yield
            return
        if self.config.opa != "private":
            raise ValueError(
                f"policy_evaluator.opa must be 'private' or 'shared', not {self.config.opa!r}"
            )
        original_endpoint = (
            self.opa_client.config.scheme,
            self.opa_client.config.hostname,
            self.opa_client.config.port,
        )
        with run_opa(bundle_path) as port:
            logger.info(f"Started a private OPA on port {port} for {bundle_path}")
            self.opa_client.config.scheme = "http"
            self.opa_client.config.hostname = "127.0.0.1"
            self.opa_client.config.port = str(port)
            try:
                yield
            finally:
                (
                    self.opa_client.config.scheme,
                    self.opa_client.config.hostname,
                    self.opa_client.config.port,
                ) = original_endpoint

    def _load_bundle(self, session) -> Tuple[OpaBundleDbo, dict, list[str]]:
        """The current bundle, its data for the platform and its rego sources."""
        opa_bundle: OpaBundleDbo | None = BundleService.get_current_bundle_metadata(
            session=session, platform=self.config.platform
        )
        if opa_bundle is None:
            raise ValueError(f"No bundle found for platform '{self.config.platform}'")

        rego_texts: list[str] = []
        data: dict = {}
        with tarfile.open(opa_bundle.bundle_path) as tar:
            for member in tar:
                if not member.isfile():
                    continue
                name: str = os.path.normpath(member.name).lstrip("/")
                extracted = tar.extractfile(member)
                if extracted is None:
                    continue
                # opa build merges all data files into a single root data.json
                if name == "data.json":
                    data = json.load(extracted)
                elif name.endswith(".rego"):
                    rego_texts.append(extracted.read().decode())
        if self.config.platform not in data or not isinstance(
            data[self.config.platform], dict
        ):
            raise ValueError(
                f"Bundle '{opa_bundle.e_tag}' contains no data object for platform '{self.config.platform}'"
            )
        return opa_bundle, data[self.config.platform], rego_texts

    def _load_users(
        self, principals: dict, fq_names: dict[str, str]
    ) -> dict[str, dict]:
        """Bundle principals, limited to those known to the DB."""
        principals = {
            name: principal
            for name, principal in principals.items()
            if principal is not None and name != "None"
        }
        missing_groups: list[str] = [
            name
            for name, principal in principals.items()
            if not isinstance(principal.get("groups"), list)
        ]
        if missing_groups:
            raise ValueError(f"Principals without a groups list: {missing_groups[:10]}")

        missing_from_db: list[str] = sorted(principals.keys() - fq_names.keys())
        if missing_from_db:
            logger.warning(
                f"Skipping {len(missing_from_db)} bundle principals missing from the DB, "
                f"e.g. {missing_from_db[:10]}"
            )
        return {
            name: principal
            for name, principal in principals.items()
            if name in fq_names
        }

    def _evaluate_grants(
        self,
        principals: dict,
        data_objects: dict,
        rego_texts: list[str],
        fq_names: dict[str, str],
        tables: list[str],
    ) -> list[Tuple[str, str]]:
        started: float = time.monotonic()
        users: dict[str, dict] = self._load_users(principals, fq_names)
        logger.info(f"Loaded {len(users)} users and {len(tables)} tables")

        literals: set[str] = collect_literals(rego_texts)
        special_users: set[str] = {
            user.strip()
            for user in self.config.special_users.split(",")
            if user.strip()
        }
        if self.config.group_profiles:
            user_profiles: list[Profile] = group(
                users,
                lambda name, principal: (
                    f"special:{name}"
                    if name in special_users
                    else user_key(name, principal, literals)
                ),
            )
            table_profiles: list[Profile] = group(
                {table: data_objects.get(table) for table in tables},
                lambda name, data_object: table_key(name, data_object, literals),
            )
        else:
            user_profiles = [Profile(members=[name]) for name in sorted(users)]
            table_profiles = [Profile(members=[name]) for name in tables]

        evaluated_users: list[str] = self._evaluated_members(user_profiles)
        evaluated_tables: list[str] = self._evaluated_members(table_profiles)
        logger.info(
            f"Grouped {len(tables):,} tables into {len(table_profiles):,} table profiles"
        )
        logger.info(
            f"Grouped {len(users):,} users into {len(user_profiles):,} user profiles; "
            f"{len(evaluated_users) * len(evaluated_tables):,} OPA checks instead of "
            f"{len(users) * len(tables):,}"
        )

        allowed: dict[str, set[str]] = self._query_opa(
            evaluated_users, evaluated_tables
        )
        logger.info(f"OPA evaluation took {time.monotonic() - started:.1f}s")

        self._self_check(user_profiles, table_profiles, evaluated_users, allowed)

        # expand: table profiles to their tables, then user profiles to their users
        grants: list[Tuple[str, str]] = []
        for user_profile in user_profiles:
            representative_allowed: set[str] = allowed[user_profile.representative]
            allowed_tables: list[str] = [
                table
                for table_profile in table_profiles
                if table_profile.representative in representative_allowed
                for table in table_profile.members
            ]
            for user in user_profile.members:
                grants.extend((fq_names[user], table) for table in allowed_tables)
        return grants

    def _evaluate_column_grants(
        self,
        principals: dict,
        data_objects: dict,
        rego_texts: list[str],
        fq_names: dict[str, str],
        table_grants: list[Tuple[str, str]],
    ) -> list[Tuple[str, str]]:
        """Store unmasked ingested columns for principals with table access."""
        users: dict[str, dict] = self._load_users(principals, fq_names)
        fq_to_user: dict[str, str] = {
            fq_name: user_name
            for user_name, fq_name in fq_names.items()
            if user_name in users
        }
        tables_by_user: dict[str, set[str]] = {}
        for principal_fq_name, table in table_grants:
            user_name: str | None = fq_to_user.get(principal_fq_name)
            if user_name is not None:
                tables_by_user.setdefault(user_name, set()).add(table)

        literals: set[str] = collect_literals(rego_texts)
        special_users: set[str] = {
            user.strip()
            for user in self.config.special_users.split(",")
            if user.strip()
        }
        if self.config.group_profiles:
            user_profiles: list[Profile] = group(
                users,
                lambda name, principal: (
                    f"special:{name}"
                    if name in special_users
                    else user_key(name, principal, literals)
                ),
            )
        else:
            user_profiles = [Profile(members=[name]) for name in sorted(users)]

        evaluated_users: list[str] = []
        requested_by_user: dict[str, set[str]] = {}
        for profile in user_profiles:
            representative_tables = tables_by_user.get(profile.representative, set())
            if not representative_tables:
                continue
            profile_users = [profile.representative]
            if profile.sample:
                profile_users.append(profile.sample)
            for user_name in profile_users:
                evaluated_users.append(user_name)
                requested: set[str] = set()
                for table in representative_tables:
                    data_object = data_objects.get(table) or {}
                    table_parts = self._split_fq_name(table)
                    if table_parts is None:
                        continue
                    for column_name in data_object.get("columns") or {}:
                        requested.add(f"{table}.{column_name}")
                requested_by_user[user_name] = requested

        masked_by_user = self._query_opa_column_masks(
            requested_by_user=requested_by_user,
            users=evaluated_users,
        )
        allowed_by_user: dict[str, set[str]] = {
            user_name: requested - masked_by_user.get(user_name, set())
            for user_name, requested in requested_by_user.items()
        }
        failures: list[str] = [
            f"user '{profile.sample}' differs from '{profile.representative}' on column decisions"
            for profile in user_profiles
            if profile.sample
            and profile.representative in allowed_by_user
            and allowed_by_user.get(profile.sample, set())
            != allowed_by_user[profile.representative]
        ]
        if failures:
            raise SelfCheckError(
                f"Column self-check failed for {len(failures)} profiles, e.g. "
                f"{'; '.join(failures[:MAX_SELF_CHECK_EXAMPLES])}. The policy depends "
                f"on something grouping ignores; set policy_evaluator.group_profiles: "
                f'"false" to evaluate every user separately'
            )

        grants: list[Tuple[str, str]] = []
        for profile in user_profiles:
            representative_allowed = allowed_by_user.get(profile.representative, set())
            for user_name in profile.members:
                if user_name not in fq_names:
                    continue
                grants.extend(
                    (fq_names[user_name], column)
                    for column in sorted(representative_allowed)
                )
        logger.info(
            f"Evaluated {sum(map(len, requested_by_user.values())):,} column decisions "
            f"for {len(evaluated_users):,} representative and sample users; "
            f"{len(grants):,} allowed columns"
        )
        return grants

    @staticmethod
    def _evaluated_members(profiles: list[Profile]) -> list[str]:
        return [profile.representative for profile in profiles] + [
            profile.sample for profile in profiles if profile.sample
        ]

    def _query_opa(self, users: list[str], tables: list[str]) -> dict[str, set[str]]:
        if not users or not tables:
            return {user: set() for user in users}
        batches: list[list[str]] = list(self._chunk(tables, self.config.batch_size))
        jobs: list[Tuple[str, list[str]]] = [
            (user, batch) for user in users for batch in batches
        ]
        logger.info(
            f"Sending {len(jobs):,} OPA batch requests with {self.config.max_workers} workers"
        )

        def run(job: Tuple[str, list[str]]) -> list[int]:
            user, batch = job
            return self.opa_client.filter_tables_batch(
                username=user,
                tables=[self._split_fq_name(table) for table in batch],
                path=self.config.opa_batch_path,
            )

        allowed: dict[str, set[str]] = {user: set() for user in users}
        with ThreadPoolExecutor(max_workers=self.config.max_workers) as executor:
            for (user, batch), indices in zip(jobs, executor.map(run, jobs)):
                allowed[user].update(batch[index] for index in indices)
        return allowed

    def _query_opa_column_masks(
        self,
        requested_by_user: dict[str, set[str]],
        users: list[str],
    ) -> dict[str, set[str]]:
        masked: dict[str, set[str]] = {user: set() for user in users}
        jobs: list[Tuple[str, list[str]]] = []
        for user in users:
            columns = sorted(requested_by_user.get(user, set()))
            jobs.extend(
                (user, batch) for batch in self._chunk(columns, self.config.batch_size)
            )
        if not jobs:
            return masked

        def run(job: Tuple[str, list[str]]) -> set[str]:
            user, batch = job
            column_tuples: list[tuple[str, str, str, str]] = []
            for fq_name in batch:
                parts = fq_name.split(".")
                if len(parts) != 4:
                    raise ValueError(f"Invalid column resource name {fq_name!r}")
                column_tuples.append((parts[0], parts[1], parts[2], parts[3]))
            indices = self.opa_client.column_masks_batch(
                username=user,
                columns=column_tuples,
                path=self.config.opa_column_mask_batch_path,
            )
            return {batch[index] for index in indices}

        with ThreadPoolExecutor(max_workers=self.config.max_workers) as executor:
            for (user, _), masked_columns in zip(jobs, executor.map(run, jobs)):
                masked[user].update(masked_columns)
        return masked

    @staticmethod
    def _self_check(
        user_profiles: list[Profile],
        table_profiles: list[Profile],
        evaluated_users: list[str],
        allowed: dict[str, set[str]],
    ) -> None:
        """Every sample must get its representative's decisions, or grouping is unsafe for this policy."""
        failures: list[str] = [
            f"user '{profile.sample}' differs from '{profile.representative}'"
            for profile in user_profiles
            if profile.sample
            and allowed[profile.sample] != allowed[profile.representative]
        ]
        for profile in table_profiles:
            if not profile.sample:
                continue
            user: str | None = next(
                (
                    user
                    for user in evaluated_users
                    if (profile.sample in allowed[user])
                    != (profile.representative in allowed[user])
                ),
                None,
            )
            if user:
                failures.append(
                    f"table '{profile.sample}' differs from '{profile.representative}' for user '{user}'"
                )

        if failures:
            raise SelfCheckError(
                f"Self-check failed for {len(failures)} profiles, e.g. "
                f"{'; '.join(failures[:MAX_SELF_CHECK_EXAMPLES])}. The policy depends on something "
                f"grouping ignores (a name or list order); set policy_evaluator.group_profiles: "
                f'"false" to evaluate every user and table on its own'
            )
        logger.info("Self-check passed")
