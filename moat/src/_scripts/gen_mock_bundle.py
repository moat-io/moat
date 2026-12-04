"""
Generate the mock bundle and check profile grouping against a real OPA.

    PYTHONPATH=moat/src CONFIG_FILE_PATH=moat/config/config.yaml \
        python moat/src/_scripts/gen_mock_bundle.py /tmp/mock_bundle [--check]

--check needs `opa` on the PATH. It runs the evaluator on the bundle, compares
40 sampled users with a plain OPA run, then adds a user whose Areas are reversed
and expects the self-check to fail.
"""

import copy
import random

import click
from policy_evaluator.src.policy_evaluator import PolicyEvaluator, SelfCheckError
from policy_evaluator.test.mock_bundle import POLICY, generate, opa_installed, run_opa, write_bundle


def _evaluator(port: int) -> PolicyEvaluator:
    evaluator = PolicyEvaluator()
    evaluator.opa_client.config.hostname = "127.0.0.1"
    evaluator.opa_client.config.port = str(port)
    evaluator.opa_client.config.timeout_seconds = "60"
    evaluator.config.max_workers = 8
    evaluator.config.special_users = ""
    evaluator.config.group_profiles = True
    return evaluator


def _grants(evaluator: PolicyEvaluator, data: dict) -> set:
    principals: dict = data["trino"]["principals"]
    data_objects: dict = data["trino"]["data_objects"]
    fq_names: dict = {name: name for name in principals} | {"svc_admin": "svc_admin"}
    return set(
        evaluator._evaluate_grants(
            principals=principals,
            data_objects=data_objects,
            rego_texts=[POLICY],
            fq_names=fq_names,
            tables=list(data_objects),
        )
    )


@click.command()
@click.argument("out_dir")
@click.option("--check", is_flag=True, default=False, help="Run the evaluator on the bundle with a real OPA")
def main(out_dir: str, check: bool) -> None:
    data: dict = generate(out_dir)
    click.echo(f"Wrote mock bundle to {out_dir}")
    if not check:
        return
    if not opa_installed():
        raise click.ClickException("opa is not installed")

    with run_opa(out_dir) as port:
        evaluator = _evaluator(port)
        grants: set = _grants(evaluator, data)
        click.echo(f"Self-check passed, {len(grants):,} grants")

        users: list[str] = random.Random(1).sample(
            sorted(name for name, principal in data["trino"]["principals"].items() if principal), 40
        )
        tables: list[str] = sorted(data["trino"]["data_objects"])
        plain: dict = evaluator._query_opa(users, tables)
        mismatched: list[str] = [
            user for user in users if plain[user] != {table for fq, table in grants if fq == user}
        ]
        if mismatched:
            raise click.ClickException(f"Sampled users differ from a plain OPA run: {mismatched}")
        click.echo(f"{len(users)} sampled users match a plain OPA run")

    # a user sharing a profile but with its Areas reversed changes the first Area
    reversed_data: dict = copy.deepcopy(data)
    principals: dict = reversed_data["trino"]["principals"]
    donor: dict = principals["user_00267"]  # first member of the first shared profile
    areas: list[str] = [a for a in donor["attributes"] if a.startswith("Area::")]
    others: list[str] = [a for a in donor["attributes"] if not a.startswith("Area::")]
    # sorts first, so it becomes the representative and the original order is sampled
    principals["aaa_reversed"] = {"attributes": list(reversed(areas)) + others, "groups": donor["groups"]}
    reversed_dir: str = f"{out_dir}_reversed"
    write_bundle(reversed_dir, reversed_data)
    with run_opa(reversed_dir) as port:
        try:
            _grants(_evaluator(port), reversed_data)
        except SelfCheckError as e:
            click.echo(f"Self-check failed as expected: {str(e)[:200]}...")
        else:
            raise click.ClickException("Self-check passed with a reversed-Areas user")


if __name__ == "__main__":
    main()
