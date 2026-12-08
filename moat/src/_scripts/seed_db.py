import click
from database import Database
from database.src.database_seeder import DatabaseSeeder


@click.command()
@click.option(
    "--performance",
    "performance_dir",
    default=None,
    help="Generate the policy evaluator performance dataset (1,244 users, 12,245 tables) into this "
    "directory and seed it instead of database.seed_data_path. Set "
    "bundle_generator.static_rego_file_path to <dir>/opa to build bundles with its policy.",
)
def main(performance_dir: str | None) -> None:
    db: Database = Database()
    # echoing tens of thousands of inserts slows the performance seed to a crawl
    db.connect(echo_statements=performance_dir is None)
    seed_data_path: str | None = None
    if performance_dir:
        from policy_evaluator.test.mock_bundle import generate, write_seed

        write_seed(performance_dir, generate(f"{performance_dir}/bundle"))
        seed_data_path = performance_dir
    DatabaseSeeder(db=db, seed_data_path=seed_data_path).seed()


if __name__ == "__main__":
    main()
