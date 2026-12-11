import json

from flask.testing import FlaskClient

from apis.scim2.src.scim_api_config import api_config


def test_get_group_schema_by_id(flask_test_client: FlaskClient):
    schema_id = "urn:ietf:params:scim:schemas:core:2.0:Group"

    response = flask_test_client.get(f"/api/scim/v2/Schemas/{schema_id}")

    assert response.status_code == 200
    assert response.headers["Content-Type"] == "application/scim+json"
    assert response.json["id"] == schema_id
    assert response.json["name"] == "Group"
    assert response.json["schemas"] == ["urn:ietf:params:scim:schemas:core:2.0:Schema"]


def test_get_schemas_discovers_matching_schema_files(
    flask_test_client: FlaskClient, tmp_path, monkeypatch
):
    schema_files = {
        "first_schema.json": {
            "schemas": ["urn:ietf:params:scim:schemas:core:2.0:Schema"],
            "id": "urn:example:schema:first",
            "name": "First",
        },
        "second_schema.json": {
            "schemas": ["urn:ietf:params:scim:schemas:core:2.0:Schema"],
            "id": "urn:example:schema:second",
            "name": "Second",
        },
    }
    for filename, schema in schema_files.items():
        (tmp_path / filename).write_text(json.dumps(schema))
    (tmp_path / "ignored.txt").write_text("not a schema")
    monkeypatch.setattr(api_config, "scim_schema_path", str(tmp_path))
    monkeypatch.setattr(api_config, "scim_schema_file_regex", r".*\.json")

    response = flask_test_client.get("/api/scim/v2/Schemas")

    assert response.status_code == 200
    assert response.headers["Content-Type"] == "application/scim+json"
    assert response.json["totalResults"] == 2
    assert sorted(response.json["Resources"], key=lambda schema: schema["id"]) == sorted(
        schema_files.values(), key=lambda schema: schema["id"]
    )


def test_get_schema_by_id_looks_up_discovered_schema(
    flask_test_client: FlaskClient, tmp_path, monkeypatch
):
    schema = {
        "schemas": ["urn:ietf:params:scim:schemas:core:2.0:Schema"],
        "id": "urn:example:schema:custom",
        "name": "Custom",
    }
    (tmp_path / "custom_schema.json").write_text(json.dumps(schema))
    monkeypatch.setattr(api_config, "scim_schema_path", str(tmp_path))
    monkeypatch.setattr(api_config, "scim_schema_file_regex", r".*_schema\.json")

    response = flask_test_client.get(
        "/api/scim/v2/Schemas/urn:example:schema:custom"
    )

    assert response.status_code == 200
    assert response.headers["Content-Type"] == "application/scim+json"
    assert response.json == schema


def test_get_schema_returns_404_for_unknown_id(
    flask_test_client: FlaskClient, tmp_path, monkeypatch
):
    monkeypatch.setattr(api_config, "scim_schema_path", str(tmp_path))
    monkeypatch.setattr(api_config, "scim_schema_file_regex", r".*\.json")

    response = flask_test_client.get(
        "/api/scim/v2/Schemas/urn:example:schema:missing"
    )

    assert response.status_code == 404
    assert response.headers["Content-Type"] == "application/scim+json"
    assert response.json["detail"] == (
        "Schema with ID urn:example:schema:missing not found"
    )
