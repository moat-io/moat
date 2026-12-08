"""
A synthetic bundle for checking profile grouping against a real OPA.

The data has the shape moat's bundle generator produces (principals with
attributes, entitlements and groups; data objects with attributes only, so table
groups are Group:: attributes), so the same data can be written straight to a
bundle or seeded into the DB for the generator to build the bundle.

The policy deliberately depends on names (svc_admin, auditor_x, ops.core.heartbeat),
on a catalog and a schema, and on list order (a user's first Area), so grouping
is only correct if the user and table keys handle all of them.
"""

import contextlib
import json
import os
import random
import shutil
import socket
import subprocess
import time
from typing import Iterator

import requests

AREAS: list[str] = [f"Area::{area}" for area in ["NORTH", "SOUTH", "EAST", "WEST", "CENTRAL", "COAST", "INLAND", "METRO", "RURAL", "OFFSHORE"]]
USES: list[str] = [f"Use::{use}" for use in ["FORECAST", "AUDIT", "PRICING", "RISK", "OPS", "MARKETING", "BILLING", "RESEARCH"]]
TIERS: list[str] = [f"Tier::{tier}" for tier in ["GOLD", "SILVER", "BRONZE"]]
GROUPS: list[str] = ["analysts", "engineers", "finance", "leadership"]
CLASSES: list[str] = ["Class::OPEN", "Class::LEVEL-1", "Class::LEVEL-2", "Class::LEVEL-3"]
SCHEMAS: dict[str, list[str]] = {
    "fin": ["ledger", "payables", "receivables", "treasury"],
    "ops": ["core", "fleet", "sys_meta"],
    "sales": ["orders", "leads", "accounts", "returns", "quotes"],
    "hr": ["people", "payroll", "recruiting"],
    "risk": ["models", "exposure", "limits", "events"],
}
HEARTBEAT: str = "ops.core.heartbeat"

POLICY: str = """package moat.trino

import rego.v1

principals := data.trino.principals
data_objects := data.trino.data_objects

allowed_principals := {"svc_admin"}

user := input.context.identity.user
table := input.action.resource.table
table_name := sprintf("%s.%s.%s", [table.catalogName, table.schemaName, table.tableName])
data_object := data_objects[table_name]
principal := principals[user]

allow if user in allowed_principals

allow if table.schemaName == "sys_meta"

allow if "Class::OPEN" in data_object.attributes

allow if {
	"Class::LEVEL-1" in data_object.attributes
	user_areas := [area | some area in principal.attributes; startswith(area, "Area::")]
	user_areas[0] in data_object.attributes
}

allow if {
	some attribute in principal.attributes
	startswith(attribute, "Use::")
	attribute in data_object.attributes
}

allow if {
	some group in principal.groups
	sprintf("Group::%s", [group]) in data_object.attributes
}

allow if {
	user == "auditor_x"
	table.catalogName == "fin"
}

allow if table_name == "ops.core.heartbeat"

batch contains i if {
	some i
	resource := input.action.filterResources[i]
	allow with input.action.resource as resource
}
"""


def _canonical(value: dict) -> str:
    return json.dumps({key: sorted(items) for key, items in value.items()}, sort_keys=True)


def _distinct(count: int, make, seen: set[str]) -> list:
    """count combinations whose sorted forms are all different, so each is its own profile."""
    combinations: list = []
    while len(combinations) < count:
        combination = make()
        key: str = _canonical(combination[-1]) + json.dumps(combination[:-1])
        if key not in seen:
            seen.add(key)
            combinations.append(combination)
    return combinations


def _sizes(members: int, combinations: int) -> list[int]:
    return [members // combinations + (1 if i < members % combinations else 0) for i in range(combinations)]


def generate(
    out_dir: str,
    unique_users: int = 266,
    shared_user_combinations: int = 69,
    shared_users: int = 975,
    unique_tables: int = 93,
    shared_table_combinations: int = 366,
    shared_tables: int = 12151,
    seed: int = 7,
) -> dict:
    """Write .manifest, policy.rego and data.json to out_dir and return the data."""
    rng: random.Random = random.Random(seed)

    def make_user() -> tuple:
        # two or three Areas so reordering them can change the first Area
        return ({
            "attributes": rng.sample(AREAS, rng.randint(2, 3)) + rng.sample(USES, rng.randint(1, 2)) + [rng.choice(TIERS)],
            "entitlements": [],
            "groups": rng.sample(GROUPS, rng.randint(0, 2)),
        },)

    def reorder_user(principal: dict) -> dict:
        # keep the first Area first, as the policy depends on it
        attributes: list[str] = principal["attributes"]
        rest: list[str] = attributes[1:]
        rng.shuffle(rest)
        return {"attributes": [attributes[0]] + rest, "entitlements": [], "groups": list(reversed(principal["groups"]))}

    principals: dict = {"None": None}
    principals["auditor_x"] = make_user()[0]
    principals["U_OpsLead"] = make_user()[0]
    user_number: int = 0
    for (principal,) in _distinct(unique_users, make_user, set()):
        user_number += 1
        principals[f"user_{user_number:05d}"] = principal
    seen_users: set[str] = {_canonical(p) for p in principals.values() if p}
    shared_combinations: list = _distinct(shared_user_combinations, make_user, seen_users)
    for (principal,), size in zip(shared_combinations, _sizes(shared_users, shared_user_combinations)):
        for member in range(size):
            user_number += 1
            principals[f"user_{user_number:05d}"] = reorder_user(principal) if member % 3 == 1 else principal

    def make_table() -> tuple:
        catalog: str = rng.choice(list(SCHEMAS))
        return (catalog, rng.choice(SCHEMAS[catalog]), {
            "attributes": [rng.choice(AREAS), rng.choice(CLASSES)]
            + rng.sample(USES, rng.randint(0, 2))
            + [rng.choice(TIERS)]
            + [f"Group::{group}" for group in rng.sample(GROUPS, rng.randint(0, 1))],
        })

    data_objects: dict = {HEARTBEAT: {"attributes": ["Class::LEVEL-3"]}}
    table_number: int = 0
    seen_tables: set[str] = set()
    for catalog, schema, data_object in _distinct(unique_tables, make_table, seen_tables):
        table_number += 1
        data_objects[f"{catalog}.{schema}.t_{table_number:06d}"] = data_object
    combinations: list = _distinct(shared_table_combinations, make_table, seen_tables)
    for (catalog, schema, data_object), size in zip(combinations, _sizes(shared_tables, shared_table_combinations)):
        for member in range(size):
            table_number += 1
            reordered: dict = {key: list(reversed(items)) for key, items in data_object.items()}
            data_objects[f"{catalog}.{schema}.t_{table_number:06d}"] = reordered if member % 3 == 1 else data_object

    data: dict = {"trino": {"principals": principals, "data_objects": data_objects}}
    write_bundle(out_dir, data)
    return data


def write_bundle(out_dir: str, data: dict) -> None:
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, ".manifest"), "w") as f:
        json.dump({"roots": [""], "rego_version": 1}, f)
    with open(os.path.join(out_dir, "policy.rego"), "w") as f:
        f.write(POLICY)
    with open(os.path.join(out_dir, "data.json"), "w") as f:
        json.dump(data, f)


def _attributes_by_key(attributes: list[str]) -> dict[str, str]:
    by_key: dict[str, list[str]] = {}
    for attribute in attributes:
        key, value = attribute.split("::", 1)
        by_key.setdefault(key, []).append(value)
    # the seeder stores one row per key; the bundle generator splits comma separated values in order
    return {key: ",".join(values) for key, values in by_key.items()}


def write_seed(out_dir: str, data: dict) -> None:
    """
    Seed files for DatabaseSeeder (out_dir/principals.json, out_dir/resources.json) and the
    policy as a static rego root (out_dir/opa/trino/policy.rego) for the bundle generator.
    Fast-path users are seeded inactive, so the DB knows them but the bundle leaves them out.
    """
    principals: dict = data["trino"]["principals"]
    seed_principals: list[dict] = [
        {
            "username": name,
            "first_name": name,
            "last_name": "Mock",
            "email": f"{name}@mock.moat.io",
            "groups": principal["groups"],
            "entitlements": principal["entitlements"],
            "attributes": _attributes_by_key(principal["attributes"]),
        }
        for name, principal in principals.items()
        if principal is not None
    ] + [
        {
            "username": "svc_admin",
            "first_name": "svc_admin",
            "last_name": "Mock",
            "email": "svc_admin@mock.moat.io",
            "groups": [],
            "entitlements": [],
            "attributes": {},
            "active": False,
        }
    ]
    seed_resources: list[dict] = [
        {
            "object_type": "table",
            "platform": "trino",
            "fq_name": fq_name,
            "attributes": [
                {"key": key, "value": value}
                for key, value in (attribute.split("::", 1) for attribute in data_object["attributes"])
            ],
        }
        for fq_name, data_object in data["trino"]["data_objects"].items()
    ]
    os.makedirs(os.path.join(out_dir, "opa", "trino"), exist_ok=True)
    with open(os.path.join(out_dir, "principals.json"), "w") as f:
        json.dump(seed_principals, f)
    with open(os.path.join(out_dir, "resources.json"), "w") as f:
        json.dump(seed_resources, f)
    with open(os.path.join(out_dir, "opa", "trino", "policy.rego"), "w") as f:
        f.write(POLICY)


def opa_installed() -> bool:
    return shutil.which("opa") is not None


@contextlib.contextmanager
def run_opa(bundle_dir: str) -> Iterator[int]:
    """An OPA server serving bundle_dir on a free local port; yields the port."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
    process = subprocess.Popen(
        ["opa", "run", "--server", "--addr", f"127.0.0.1:{port}", "--bundle", bundle_dir],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(100):
            with contextlib.suppress(requests.RequestException):
                if requests.get(f"http://127.0.0.1:{port}/health", timeout=1).ok:
                    break
            time.sleep(0.1)
        else:
            raise RuntimeError("OPA did not start")
        yield port
    finally:
        process.terminate()
        process.wait()
