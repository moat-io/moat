import click
from database import Database
from database.src.database_seeder import DatabaseSeeder


@click.command()
@click.option(
    "--generate-performance",
    "performance_dir",
    default=None,
    help="Write the policy evaluator performance dataset (1,244 users, 12,245 tables and its policy "
    "under opa/) to this directory instead of seeding, e.g. moat/seed_data/performance. The data "
    "is deterministic, so regenerating gives the same files.",
)
@click.option("--echo", is_flag=True, default=False, help="Echo the SQL statements while seeding")
def main(performance_dir: str | None, echo: bool) -> None:
    """Seed the database from database.seed_data_path."""
    if performance_dir:
        import tempfile

        from policy_evaluator.test.mock_bundle import generate, write_seed

        with tempfile.TemporaryDirectory() as bundle_dir:
            write_seed(performance_dir, generate(bundle_dir))
        click.echo(f"Wrote the performance dataset to {performance_dir}")
        return

    db: Database = Database()
    # echoing tens of thousands of inserts slows the performance seed to a crawl
    db.connect(echo_statements=echo)
    DatabaseSeeder(db=db).seed()


if __name__ == "__main__":
    main()
