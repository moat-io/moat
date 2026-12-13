"""
Benchmark the policy evaluator's result merge and snapshots on the configured database.

Merges --runs evaluations of --grants grants each, shaped like the performance dataset
(--tables tables per user); consecutive runs share --overlap of their grants. Then repeats the
last run unchanged and times history, diff, rollback, promote and gc. Everything is written
under the platform 'benchmark' and deleted at the end unless --keep.

    CONFIG_FILE_PATH=<config> PYTHONPATH=moat/src \\
      python moat/src/_scripts/benchmark_policy_snapshots.py --grants 1000000
"""
import argparse
import resource
import sys
import time
from itertools import batched

from database import Database
from models import (
    OpaBundleDbo,
    PolicyEvaluatorGrantDbo,
    PolicyEvaluatorResultDbo,
    PolicyEvaluatorSnapshotDbo,
    PolicyEvaluatorStateDbo,
)
from repositories import PolicyEvaluatorResultRepository, PolicyEvaluatorSnapshotRepository
from sqlalchemy import event, text

PLATFORM: str = "benchmark"
ACTION: str = "FilterTables"


def peak_rss_mb() -> float:
    # bytes on macOS, kilobytes on Linux
    peak: int = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / 2**20 if sys.platform == "darwin" else peak / 2**10


def timed(label: str, action):
    started: float = time.monotonic()
    result = action()
    print(f"{label:<44} {time.monotonic() - started:9.1f}s   peak RSS {peak_rss_mb():7.0f} MB", flush=True)
    return result


def trace_slow_statements(engine) -> None:
    @event.listens_for(engine, "before_cursor_execute")
    def before(conn, cursor, statement, parameters, context, executemany):
        conn.info["statement_started"] = time.monotonic()

    @event.listens_for(engine, "after_cursor_execute")
    def after(conn, cursor, statement, parameters, context, executemany):
        elapsed: float = time.monotonic() - conn.info.pop("statement_started")
        if elapsed > 1:
            print(f"      {elapsed:7.1f}s  {' '.join(statement.split())[:110]}", flush=True)


def run_grants(run: int, grants: int, tables: int, shift: int) -> list[tuple[str, str]]:
    start: int = run * shift
    return [
        (f"bench/user-{index // tables:06d}", f"bench_catalog.schema_{index % tables // 1000:02d}.table_{index % tables:05d}")
        for index in range(start, start + grants)
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--grants", type=int, default=1_000_000)
    parser.add_argument("--tables", type=int, default=12_245)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--overlap", type=float, default=0.8)
    parser.add_argument("--retain", type=int, default=2)
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--trace", action="store_true", help="print SQL statements taking over a second")
    parser.add_argument(
        "--pg-set", action="append", default=[], metavar="NAME=VALUE",
        help="Postgres setting for every connection, e.g. enable_nestloop=off; repeatable",
    )
    args = parser.parse_args()

    database = Database()
    database.connect()
    if args.trace:
        trace_slow_statements(database.engine)
    for setting in args.pg_set:
        name, _, value = setting.partition("=")

        @event.listens_for(database.engine, "connect")
        def apply_setting(dbapi_connection, record, name=name, value=value):
            with dbapi_connection.cursor() as cursor:
                cursor.execute(f"SET {name} = {value}")
            dbapi_connection.commit()

    if args.pg_set:
        print(f"settings: {', '.join(args.pg_set)}")
    shift: int = int(args.grants * (1 - args.overlap))
    print(
        f"{args.runs} runs of {args.grants:,} grants, {args.overlap:.0%} overlap "
        f"({shift:,} new per run), {args.tables:,} tables per user, "
        f"{database.engine.dialect.name}"
    )

    def merge(run: int, grants: list[tuple[str, str]]):
        with database.Session.begin() as session:
            return PolicyEvaluatorResultRepository.merge_results(
                session=session,
                platform=PLATFORM,
                action=ACTION,
                grants=grants,
                opa_bundle=OpaBundleDbo(e_tag=f"bench-{run}", policy_hash=f"bench-{run}"),
            )

    snapshot_ids: list[int] = []
    grants: list[tuple[str, str]] = []
    for run in range(args.runs):
        grants = run_grants(run, args.grants, args.tables, shift)
        counts = timed(f"merge run {run + 1}", lambda: merge(run, grants))
        print(f"    new={counts.new_grants:,} added={counts.added:,} removed={counts.removed:,}")
        snapshot_ids.append(counts.snapshot_id)
    counts = timed("merge unchanged (100% overlap)", lambda: merge(args.runs, grants))
    print(f"    new={counts.new_grants:,} added={counts.added:,} removed={counts.removed:,}")
    del grants

    with database.Session.begin() as session:
        if database.engine.dialect.name == "postgresql":
            for table in ("policy_evaluator_results", "policy_evaluator_grants", "policy_evaluator_snapshots"):
                size = session.execute(
                    text(f"SELECT pg_size_pretty(pg_total_relation_size('{table}'))")
                ).scalar()
                print(f"    {table:<32} {size}")
        largest = session.execute(
            text(
                "SELECT max(octet_length(membership)) FROM policy_evaluator_snapshots "
                "WHERE platform = :p"
            ),
            {"p": PLATFORM},
        ).scalar()
        print(f"    largest snapshot bitmap          {largest / 2**20:.1f} MB")

    with database.Session.begin() as session:
        timed("list snapshots", lambda: PolicyEvaluatorSnapshotRepository.list_snapshots(session, PLATFORM, ACTION))
        diff = timed(
            "diff first vs last (counts)",
            lambda: PolicyEvaluatorSnapshotRepository.diff(session, snapshot_ids[0], snapshot_ids[-1]),
        )
        print(f"    added={len(diff.added):,} removed={len(diff.removed):,} unchanged={diff.unchanged_count:,}")
        timed(
            "diff page of 100 added grants",
            lambda: PolicyEvaluatorSnapshotRepository.get_grants(session, list(diff.added[:100])),
        )

    def activate(snapshot_id: int):
        with database.Session.begin() as session:
            return PolicyEvaluatorSnapshotRepository.activate(session, PLATFORM, ACTION, snapshot_id)

    added, removed = timed("rollback to first snapshot", lambda: activate(snapshot_ids[0]))
    print(f"    added={added:,} removed={removed:,}")
    with database.Session.begin() as session:
        latest: int = PolicyEvaluatorSnapshotRepository.get_state(session, PLATFORM, ACTION).latest_snapshot_id
    added, removed = timed("promote latest", lambda: activate(latest))
    print(f"    added={added:,} removed={removed:,}")

    def expire():
        with database.Session.begin() as session:
            return PolicyEvaluatorSnapshotRepository.expire(session, PLATFORM, ACTION, args.retain)

    expiry = timed(f"gc: expire beyond {args.retain}", expire)

    def delete_unreferenced() -> int:
        deleted: int = 0
        for page in batched(expiry.unreferenced_grant_ids, 1000):
            with database.Session.begin() as session:
                deleted += PolicyEvaluatorSnapshotRepository.delete_grants(
                    session, PLATFORM, ACTION, list(page), expiry.latest_snapshot_id
                )
        return deleted

    deleted = timed("gc: delete unreferenced grants", delete_unreferenced)
    print(f"    expired={expiry.expired} deleted={deleted:,}")

    if not args.keep:
        def clean_up() -> None:
            with database.Session.begin() as session:
                for dbo in (
                    PolicyEvaluatorResultDbo,
                    PolicyEvaluatorGrantDbo,
                    PolicyEvaluatorSnapshotDbo,
                    PolicyEvaluatorStateDbo,
                ):
                    session.query(dbo).filter(dbo.platform == PLATFORM).delete(synchronize_session=False)

        timed("clean up", clean_up)


if __name__ == "__main__":
    main()
