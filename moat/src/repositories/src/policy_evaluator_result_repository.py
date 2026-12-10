from dataclasses import dataclass
from datetime import datetime
from typing import Iterator, Tuple

from models import OpaBundleDbo, PolicyEvaluatorResultDbo
from sqlalchemy import (
    Column,
    MetaData,
    String,
    Table,
    and_,
    delete,
    desc,
    false,
    func,
    insert,
    literal,
    or_,
    select,
    text,
    true,
    update,
)
from sqlalchemy.orm import Query

from .repository_base import RepositoryBase


@dataclass
class MergeResultCounts:
    inserted: int = 0
    reactivated: int = 0
    deactivated: int = 0


class PolicyEvaluatorResultRepository(RepositoryBase):

    @staticmethod
    def get_active_grants_by_platform(
        session, platform: str
    ) -> Iterator[Tuple[str, str, str]]:
        """Stream active (principal, resource, action) grants in stable order."""
        rows = (
            session.query(
                PolicyEvaluatorResultDbo.principal_fq_name,
                PolicyEvaluatorResultDbo.resource_fq_name,
                PolicyEvaluatorResultDbo.action,
            )
            .filter(
                PolicyEvaluatorResultDbo.platform == platform,
                PolicyEvaluatorResultDbo.active == True,
            )
            .order_by(
                PolicyEvaluatorResultDbo.principal_fq_name,
                PolicyEvaluatorResultDbo.resource_fq_name,
                PolicyEvaluatorResultDbo.action,
            )
            .yield_per(1000)
        )
        for principal_fq_name, resource_fq_name, action in rows:
            yield principal_fq_name, resource_fq_name, action

    @staticmethod
    def get_all_with_search_and_pagination(
        session,
        sort_col_name: str,
        page_number: int,
        page_size: int,
        sort_ascending: bool = True,
        search_term: str = "",
        platform: str | None = None,
        resource_prefix: str | None = None,
        newer_than: datetime | None = None,
    ) -> Tuple[int, list[PolicyEvaluatorResultDbo]]:
        sort_columns = {
            "platform": PolicyEvaluatorResultDbo.platform,
            "principal_fq_name": PolicyEvaluatorResultDbo.principal_fq_name,
            "resource_fq_name": PolicyEvaluatorResultDbo.resource_fq_name,
            "active": PolicyEvaluatorResultDbo.active,
            "record_created_date": PolicyEvaluatorResultDbo.record_created_date,
        }
        sort_column = sort_columns.get(
            sort_col_name, PolicyEvaluatorResultDbo.record_created_date
        )

        query: Query = session.query(PolicyEvaluatorResultDbo)
        if platform:
            query = query.filter(PolicyEvaluatorResultDbo.platform == platform)
        if resource_prefix:
            query = query.filter(
                PolicyEvaluatorResultDbo.resource_fq_name.startswith(
                    resource_prefix, autoescape=True
                )
            )
        if newer_than:
            query = query.filter(
                PolicyEvaluatorResultDbo.record_created_date > newer_than
            )
        if search_term:
            for term in search_term.split():
                wildcard: str = f"%{term}%"
                query = query.filter(
                    or_(
                        PolicyEvaluatorResultDbo.principal_fq_name.ilike(wildcard),
                        PolicyEvaluatorResultDbo.resource_fq_name.ilike(wildcard),
                    )
                )

        total_count: int = query.count()
        ordering = sort_column if sort_ascending else desc(sort_column)
        rows: list[PolicyEvaluatorResultDbo] = (
            query.order_by(ordering, PolicyEvaluatorResultDbo.id)
            .offset(page_number * page_size)
            .limit(page_size)
            .all()
        )
        return total_count, rows

    @staticmethod
    def get_all_active(session) -> Tuple[int, list[PolicyEvaluatorResultDbo]]:
        query: Query = session.query(PolicyEvaluatorResultDbo).filter(
            PolicyEvaluatorResultDbo.active == True
        )
        return query.count(), query.all()

    @staticmethod
    def merge_results(
        session,
        platform: str,
        action: str,
        grants: list[Tuple[str, str]],
        opa_bundle: OpaBundleDbo,
    ) -> MergeResultCounts:
        """
        Reconcile the stored evaluation results for a given platform/action with
        the freshly computed set of allowed (principal_fq_name, resource_fq_name)
        grants.

        * grants not yet present are inserted (record_created_date defaults to now)
        * grants present but previously soft-deleted are reactivated
        * stored active grants no longer present are soft-deleted

        Changed rows explicitly set record_updated_date (covering MySQL as well as
        Postgres's BEFORE UPDATE trigger) and record the bundle that produced the change.
        """
        # set based, as millions of grants are too many to load as ORM objects
        results = PolicyEvaluatorResultDbo.__table__
        staged = Table(
            "tmp_policy_evaluator_grants",
            MetaData(),
            Column("principal_fq_name", String(512)),
            Column("resource_fq_name", String(512)),
            prefixes=["TEMPORARY"],
        )
        connection = session.connection()
        is_mysql: bool = connection.dialect.name == "mysql"
        if is_mysql:
            # DROP TEMPORARY TABLE avoids MySQL's implicit transaction commit on plain DROP TABLE,
            # and an inline prefix index avoids O(N^2) nested-loop scans on EXISTS checks.
            connection.execute(text(f"DROP TEMPORARY TABLE IF EXISTS {staged.name}"))
            connection.execute(
                text(
                    f"CREATE TEMPORARY TABLE {staged.name} ("
                    "principal_fq_name VARCHAR(512), "
                    "resource_fq_name VARCHAR(512), "
                    "INDEX ix_tmp_pe_grants (principal_fq_name(255), resource_fq_name(255))"
                    ")"
                )
            )
        else:
            staged.drop(connection, checkfirst=True)
            staged.create(connection)

        try:
            rows: set[Tuple[str, str]] = set(grants)
            if connection.dialect.name == "postgresql":
                with connection.connection.cursor() as cursor:
                    with cursor.copy(
                        f"COPY {staged.name} (principal_fq_name, resource_fq_name) FROM STDIN"
                    ) as copy:
                        for row in rows:
                            copy.write_row(row)
                # temp tables are never auto-analyzed, and stale stats on the results table
                # make the planner pick a nested loop over millions of rows
                connection.execute(text(f"ANALYZE {staged.name}, {results.name}"))
            elif rows:
                connection.execute(
                    staged.insert(),
                    [{"principal_fq_name": p, "resource_fq_name": r} for p, r in rows],
                )

            def is_staged(row):
                return (
                    select(1)
                    .select_from(staged)
                    .where(
                        staged.c.principal_fq_name == row.c.principal_fq_name,
                        staged.c.resource_fq_name == row.c.resource_fq_name,
                    )
                    .exists()
                )

            in_scope = and_(results.c.platform == platform, results.c.action == action)
            bundle = {
                "bundle_e_tag": opa_bundle.e_tag,
                "bundle_policy_hash": opa_bundle.policy_hash,
            }
            counts: MergeResultCounts = MergeResultCounts()
            counts.deactivated = connection.execute(
                update(results)
                .where(in_scope, results.c.active == true(), ~is_staged(results))
                .values(active=False, record_updated_date=func.now(), **bundle)
            ).rowcount
            counts.reactivated = connection.execute(
                update(results)
                .where(in_scope, results.c.active == false(), is_staged(results))
                .values(active=True, record_updated_date=func.now(), **bundle)
            ).rowcount
            # drop staged grants that already have a row, so the insert below never reads the table
            # it writes to (with stale stats that plans a scan of the growing table per inserted row)
            connection.execute(
                delete(staged).where(
                    select(1)
                    .select_from(results)
                    .where(
                        in_scope,
                        results.c.principal_fq_name == staged.c.principal_fq_name,
                        results.c.resource_fq_name == staged.c.resource_fq_name,
                    )
                    .exists()
                )
            )
            counts.inserted = connection.execute(
                # SQLAlchemy reports -1 for an INSERT's rowcount unless asked to keep it
                insert(results)
                .execution_options(preserve_rowcount=True)
                .from_select(
                    [
                        "principal_fq_name",
                        "resource_fq_name",
                        "platform",
                        "action",
                        "active",
                        *bundle,
                    ],
                    select(
                        staged.c.principal_fq_name,
                        staged.c.resource_fq_name,
                        literal(platform),
                        literal(action),
                        true(),
                        literal(opa_bundle.e_tag),
                        literal(opa_bundle.policy_hash),
                    ),
                )
            ).rowcount
            return counts
        finally:
            if is_mysql:
                connection.execute(
                    text(f"DROP TEMPORARY TABLE IF EXISTS {staged.name}")
                )
            else:
                staged.drop(connection, checkfirst=True)
