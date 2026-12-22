import json
from flask.testing import FlaskClient
from unittest.mock import patch
from typing import Tuple
import pytest

from database import Database
from models import (
    PrincipalAttributeDbo,
    PrincipalDbo,
    PrincipalGroupDbo,
    PrincipalGroupMemberDbo,
)
from apis.scim2.src.scim_api_config import api_config

MOATIO_SCHEMA = "urn:ietf:params:scim:schemas:extension:moatio:2.0:User"

ALICE_USER_DATA = {
    "schemas": [
        "urn:ietf:params:scim:schemas:core:2.0:User",
        MOATIO_SCHEMA,
    ],
    "externalId": "alice.cooper@source",
    "userName": "alice.cooper",
    "name": {"givenName": "Alice", "familyName": "Cooper"},
    "email": "alice.cooper@moat.io",
    "active": True,
    MOATIO_SCHEMA: {
        "attributes": [
            {"Key": "Employee", "Values": ["True"]},
            {"Key": "Redact", "Values": ["PII"]},
            {"Key": "Domain", "Values": ["Sales", "Customer", "HR"]},
        ],
        "trinoUsername": "alice.cooper",
        "entraObjectId": "1234567890",
        "redshiftUsername": "alice.cooper",
    },
}


def test_auth_failure(flask_test_client: FlaskClient):
    response = flask_test_client.get(
        "/api/scim/v2/Users",
        headers={"Authorization": "Bearer wrong-token"},
    )
    assert response.status_code == 401
    assert response.json == {
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
        "detail": f"Authentication failed",
        "status": "401",
    }


def test_create_user(flask_test_client: FlaskClient, database_empty: Database):
    """
    A post to this endpoint should create a new user in the database.
    If this username already exists, the endpoint should return a 409 error.
    The source_type should be set to "scim" and the source_uid should be set to a UUID.
    The response should contain the same content which was sent in, plus the id field
    """

    user_data = ALICE_USER_DATA.copy()

    with patch(
        "apis.scim2.src.users_api.create_id",
        return_value="12345678-1234-5678-1234-567812345678",
    ):
        response = flask_test_client.post(
            "/api/scim/v2/Users",
            data=json.dumps(user_data),
            content_type="application/json",
            headers={"Authorization": "Bearer scim-token"},
        )

        assert response.status_code == 201
        assert response.headers["Content-Type"] == "application/scim+json"
        response_payload: dict = response.get_json()

        # we should get the same content back with the user id
        assert response_payload == user_data | {
            "id": "12345678-1234-5678-1234-567812345678"
        }

        with database_empty.Session.begin() as session:
            principal: PrincipalDbo | None = (
                session.query(PrincipalDbo)
                .filter(
                    PrincipalDbo.source_uid == "12345678-1234-5678-1234-567812345678"
                )
                .first()
            )
            assert principal is not None

            assert principal.fq_name == "alice.cooper"
            assert principal.first_name == "Alice"
            assert principal.last_name == "Cooper"
            assert principal.user_name == "alice.cooper"
            assert principal.email == "alice.cooper@moat.io"
            assert principal.source_uid == "12345678-1234-5678-1234-567812345678"
            assert principal.external_id == "alice.cooper@source"
            assert principal.source_type == "SCIM"
            assert principal.active is True
            assert [
                (a.attribute_key, a.attribute_value) for a in principal.attributes
            ] == [
                ("Employee", "True"),
                ("Redact", "PII"),
                ("Domain", "Sales,Customer,HR"),
            ]


def test_create_user_with_confliction(
    flask_test_client: FlaskClient, database_empty: Database
):
    external_id = "duplicate-external-id-test"
    first_user = ALICE_USER_DATA | {
        "externalId": external_id,
        "userName": "external-id-conflict-test",
        "name": {"givenName": "Conflict", "familyName": "Test"},
        "email": "external-id-conflict-test@moat.io",
    }
    duplicate_user = first_user | {
        "userName": "alice.cooper.duplicate",
        "email": "alice.cooper.duplicate@moat.io",
    }

    with patch(
        "apis.scim2.src.users_api.create_id",
        return_value="external-id-conflict-test-user",
    ):
        create_response = flask_test_client.post(
            "/api/scim/v2/Users",
            data=json.dumps(first_user),
            content_type="application/json",
            headers={"Authorization": "Bearer scim-token"},
        )
        assert create_response.status_code == 201
        auth_headers = dict(create_response.request.headers)
        try:
            response = flask_test_client.post(
                "/api/scim/v2/Users",
                data=json.dumps(duplicate_user),
                content_type="application/json",
                headers=auth_headers,
            )
            assert response.status_code == 409
            assert response.headers["Content-Type"] == "application/scim+json"
            assert response.json == {
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                "detail": f"User with externalId {external_id} already exists",
                "status": 409,
            }
        finally:
            delete_response = flask_test_client.delete(
                f"/api/scim/v2/Users/{create_response.json['id']}",
                headers=auth_headers,
            )
            assert delete_response.status_code == 204


def test_get_users(flask_test_client: FlaskClient):
    response = flask_test_client.get(
        f"/api/scim/v2/Users",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.status_code == 200
    assert response.headers["Content-Type"] == "application/scim+json"

    assert response.json == {
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:ListResponse"],
        "totalResults": 1,
        "startIndex": 1,
        "itemsPerPage": 10000,
        "Resources": [ALICE_USER_DATA | {"id": "12345678-1234-5678-1234-567812345678"}],
    }


@pytest.mark.parametrize(
    "filter_attribute", ["externalId", "userName", "email", "active"]
)
def test_get_users_with_eq_filter(
    flask_test_client: FlaskClient,
    filter_attribute: str,
):
    marker = f"eq-filter-{filter_attribute.lower()}"
    user_data = ALICE_USER_DATA | {
        "externalId": f"{marker}@source",
        "userName": marker,
        "email": f"{marker}@moat.io",
        "active": False,
        "name": {"givenName": "Filter", "familyName": marker},
    }
    filter_value = (
        "false"
        if filter_attribute == "active"
        else json.dumps(user_data[filter_attribute])
    )
    filter_expression = f"{filter_attribute} eq {filter_value}"
    headers = {"Authorization": f"Bearer {api_config.api_key}"}
    with patch("apis.scim2.src.users_api.create_id", return_value=f"{marker}-id"):
        create_response = flask_test_client.post(
            "/api/scim/v2/Users",
            data=json.dumps(user_data),
            content_type="application/json",
            headers=headers,
        )
    assert create_response.status_code == 201
    created_user = create_response.json

    try:
        response = flask_test_client.get(
            "/api/scim/v2/Users",
            query_string={"filter": filter_expression},
            headers=headers,
        )

        assert response.status_code == 200
        resources = response.json["Resources"]
        assert created_user in resources
        if filter_attribute == "active":
            assert all(resource["active"] is False for resource in resources)
        else:
            assert resources == [created_user]
    finally:
        delete_response = flask_test_client.delete(
            f"/api/scim/v2/Users/{created_user['id']}", headers=headers
        )
        assert delete_response.status_code == 204


def test_get_users_includes_other_sources(
    flask_test_client: FlaskClient, database_empty: Database
):
    with database_empty.Session.begin() as session:
        session.add(
            PrincipalDbo(
                fq_name="other.source.user",
                source_type="other-source",
                source_uid="other-source-user",
            )
        )

    response = flask_test_client.get(
        "/api/scim/v2/Users",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.status_code == 200
    assert response.json["totalResults"] == 2
    assert len(response.json["Resources"]) == 2
    assert {resource["id"] for resource in response.json["Resources"]} == {
        "12345678-1234-5678-1234-567812345678",
        "other-source-user",
    }


def test_get_user(flask_test_client: FlaskClient):
    user_id: str = "12345678-1234-5678-1234-567812345678"
    response = flask_test_client.get(
        f"/api/scim/v2/Users/{user_id}",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.status_code == 200
    assert response.headers["Content-Type"] == "application/scim+json"
    assert response.json == ALICE_USER_DATA | {
        "id": "12345678-1234-5678-1234-567812345678"
    }


def test_get_user_not_found(flask_test_client: FlaskClient):
    user_id: str = "c0835e00-1859-4927-8293-e2fd064fda0a"
    response = flask_test_client.get(
        f"/api/scim/v2/Users/{user_id}",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.status_code == 404
    assert response.headers["Content-Type"] == "application/scim+json"
    assert response.json == {
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
        "detail": f"User with ID c0835e00-1859-4927-8293-e2fd064fda0a not found",
        "status": 404,
    }


def test_update_user(flask_test_client: FlaskClient, database_empty: Database):
    user_id: str = "12345678-1234-5678-1234-567812345678"
    response = flask_test_client.get(
        f"/api/scim/v2/Users/{user_id}",
        headers={"Authorization": "Bearer scim-token"},
    )
    assert response.status_code == 200

    # change the user data and PUT it back
    user_data = {
        "schemas": [
            "urn:ietf:params:scim:schemas:core:2.0:User",
            MOATIO_SCHEMA,
        ],
        "id": "12345678-1234-5678-1234-567812345678",
        "userName": "boris.yeltsin",
        "name": {"givenName": "Boris", "familyName": "Yeltsin"},
        "email": "boris.yeltsin@moat.io",
        "active": False,
        MOATIO_SCHEMA: {
            "attributes": [],
            "trinoUsername": "boris.yeltsin",
            "entraObjectId": "1234567890",
            "redshiftUsername": "boris.yeltsin",
        },
    }

    response = flask_test_client.put(
        f"/api/scim/v2/Users/{user_id}",
        data=json.dumps(user_data),
        content_type="application/json",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.status_code == 200
    assert response.headers["Content-Type"] == "application/scim+json"
    assert response.json == user_data

    with database_empty.Session.begin() as session:
        principal: PrincipalDbo | None = (
            session.query(PrincipalDbo)
            .filter(PrincipalDbo.source_uid == "12345678-1234-5678-1234-567812345678")
            .first()
        )
        assert principal is not None

        assert principal.fq_name == "boris.yeltsin"
        assert principal.first_name == "Boris"
        assert principal.last_name == "Yeltsin"
        assert principal.user_name == "boris.yeltsin"
        assert principal.email == "boris.yeltsin@moat.io"
        assert principal.source_uid == "12345678-1234-5678-1234-567812345678"
        assert principal.source_type == "SCIM"
        assert principal.scim_payload == user_data
        assert principal.active is False


def test_update_user_not_found(flask_test_client: FlaskClient):
    user_id: str = "d0835e00-1859-4927-8293-e2fd064fda0a"
    response = flask_test_client.put(
        f"/api/scim/v2/Users/{user_id}",
        data=json.dumps({}),
        content_type="application/json",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.status_code == 404
    assert response.headers["Content-Type"] == "application/scim+json"
    assert response.json == {
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
        "detail": f"User with ID {user_id} not found",
        "status": 404,
    }


def test_delete_user(flask_test_client: FlaskClient):
    user_id: str = "12345678-1234-5678-1234-567812345678"
    response = flask_test_client.delete(
        f"/api/scim/v2/Users/{user_id}",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.status_code == 204
    assert response.headers["Content-Type"] == "application/scim+json"


def test_delete_user_deletes_attributes_and_group_memberships(
    flask_test_client: FlaskClient, database_empty: Database
):
    user_id: str = "delete-me"
    user_data = ALICE_USER_DATA | {"userName": "delete.me"}
    with patch("apis.scim2.src.users_api.create_id", return_value=user_id):
        response = flask_test_client.post(
            "/api/scim/v2/Users",
            data=json.dumps(user_data),
            content_type="application/json",
            headers={"Authorization": "Bearer scim-token"},
        )
    assert response.status_code == 201
    with database_empty.Session.begin() as session:
        group = PrincipalGroupDbo(fq_name="delete.me.group", source_type="SCIM")
        group.members.append(PrincipalGroupMemberDbo(member_fq_name="delete.me"))
        session.add(group)

    response = flask_test_client.delete(
        f"/api/scim/v2/Users/{user_id}",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.status_code == 204
    with database_empty.Session.begin() as session:
        assert (
            session.query(PrincipalAttributeDbo)
            .filter(PrincipalAttributeDbo.fq_name == "delete.me")
            .count()
            == 0
        )
        assert (
            session.query(PrincipalGroupMemberDbo)
            .filter(PrincipalGroupMemberDbo.member_fq_name == "delete.me")
            .count()
            == 0
        )


def test_delete_user_not_found(flask_test_client: FlaskClient):
    user_id: str = "c0835e00-1859-4927-8293-e2fd064fda0a"
    response = flask_test_client.delete(
        f"/api/scim/v2/Users/{user_id}",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.status_code == 404
    assert response.headers["Content-Type"] == "application/scim+json"
    assert response.json == {
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
        "detail": f"User with ID c0835e00-1859-4927-8293-e2fd064fda0a not found",
        "status": 404,
    }


def assert_attributes_match(
    principal: PrincipalDbo,
    expected_attributes: list[Tuple[str, str]],
):
    actual_attributes: list[Tuple[str, str]] = sorted(
        (a.attribute_key, a.attribute_value) for a in principal.attributes
    )
    assert actual_attributes == sorted(expected_attributes)


@patch(
    "apis.scim2.src.users_api.create_id",
    return_value="generated-by-moat",
)
def test_create_user_with_source_id(
    _create_id, flask_test_client: FlaskClient, database_empty: Database
):
    """
    A post to this endpoint should create a new user in the database.
    If this username already exists, the endpoint should return a 409 error.
    The source_type should be set to "scim" and the source_uid should be set to a UUID.
    The response should contain the same content which was sent in, plus the id field
    """

    user_data = {
        "schemas": [
            "urn:ietf:params:scim:schemas:core:2.0:User",
            MOATIO_SCHEMA,
        ],
        "id": "client-defined-id",
        "externalId": "bob.builder@source",
        "userName": "bob.builder",
        "name": {"givenName": "Bob", "familyName": "Builder"},
        "email": "bob.builder@moat.io",
        "active": True,
        MOATIO_SCHEMA: {
            "attributes": [
                {"Key": "Employee", "Values": ["True"]},
                {"Key": "Redact", "Values": ["PII"]},
                {"Key": "Domain", "Values": ["Sales", "Customer", "HR"]},
            ],
            "trinoUsername": "bob.builder",
            "entraObjectId": "1234567890",
            "redshiftUsername": "bob.builder",
        },
    }

    response = flask_test_client.post(
        "/api/scim/v2/Users",
        data=json.dumps(user_data),
        content_type="application/json",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.status_code == 201
    assert response.headers["Content-Type"] == "application/scim+json"
    response_payload: dict = response.get_json()

    # Moat owns id; externalId is returned unchanged.
    assert response_payload == user_data | {"id": "generated-by-moat"}

    with database_empty.Session.begin() as session:
        principal: PrincipalDbo | None = (
            session.query(PrincipalDbo)
            .filter(PrincipalDbo.source_uid == "generated-by-moat")
            .first()
        )
        assert principal is not None

        assert principal.fq_name == "bob.builder"
        assert principal.first_name == "Bob"
        assert principal.last_name == "Builder"
        assert principal.user_name == "bob.builder"
        assert principal.email == "bob.builder@moat.io"
        assert principal.source_uid == "generated-by-moat"
        assert principal.external_id == "bob.builder@source"
        assert principal.source_type == "SCIM"
        assert principal.scim_payload == user_data | {"id": "generated-by-moat"}

        # custom schema items should map to attributes on the PrincipalDbo model
        assert_attributes_match(
            principal,
            [
                ("Employee", "True"),
                ("Redact", "PII"),
                ("Domain", "Sales,Customer,HR"),
            ],
        )


def _get_updated_attributes(
    client: FlaskClient, db: Database, user_data: dict
) -> list[Tuple[str, str]]:
    user_id: str = "generated-by-moat"
    response = client.put(
        f"/api/scim/v2/Users/{user_id}",
        data=json.dumps(user_data),
        content_type="application/json",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.status_code == 200
    assert response.headers["Content-Type"] == "application/scim+json"
    assert response.json == user_data

    with db.Session.begin() as session:
        principal: PrincipalDbo | None = (
            session.query(PrincipalDbo)
            .filter(PrincipalDbo.source_uid == "generated-by-moat")
            .first()
        )
        assert principal is not None
        actual_attributes: list[Tuple[str, str]] = sorted(
            (a.attribute_key, a.attribute_value) for a in principal.attributes
        )
    return actual_attributes


def _get_user_data(client: FlaskClient, user_id: str = "generated-by-moat") -> dict:
    response = client.get(
        f"/api/scim/v2/Users/{user_id}",
        headers={"Authorization": "Bearer scim-token"},
    )
    assert response.status_code == 200
    assert response.headers["Content-Type"] == "application/scim+json"
    return response.json


def test_update_user_add_attribute(
    flask_test_client: FlaskClient, database_empty: Database
):
    # add a new attribute to the user
    user_data = _get_user_data(flask_test_client)
    user_data[MOATIO_SCHEMA]["attributes"].append(
        {"Key": "Department", "Values": ["Sales"]}
    )

    assert _get_updated_attributes(flask_test_client, database_empty, user_data) == [
        ("Department", "Sales"),
        ("Domain", "Sales,Customer,HR"),
        ("Employee", "True"),
        ("Redact", "PII"),
    ]


def test_update_user_remove_scalar_attribute(
    flask_test_client: FlaskClient, database_empty: Database
):
    user_data = _get_user_data(flask_test_client)
    user_data[MOATIO_SCHEMA]["attributes"] = [
        attribute
        for attribute in user_data[MOATIO_SCHEMA]["attributes"]
        if attribute["Key"] != "Redact"
    ]

    assert _get_updated_attributes(flask_test_client, database_empty, user_data) == [
        ("Department", "Sales"),
        ("Domain", "Sales,Customer,HR"),
        ("Employee", "True"),
    ]


def test_update_user_change_scalar_attribute(
    flask_test_client: FlaskClient, database_empty: Database
):
    user_data = _get_user_data(flask_test_client)
    department = next(
        attribute
        for attribute in user_data[MOATIO_SCHEMA]["attributes"]
        if attribute["Key"] == "Department"
    )
    department["Values"] = ["Nonsense"]

    assert _get_updated_attributes(flask_test_client, database_empty, user_data) == [
        ("Department", "Nonsense"),
        ("Domain", "Sales,Customer,HR"),
        ("Employee", "True"),
    ]


def test_update_user_remove_array_item_attribute(
    flask_test_client: FlaskClient, database_empty: Database
):
    user_data = _get_user_data(flask_test_client)
    domain = next(
        attribute
        for attribute in user_data[MOATIO_SCHEMA]["attributes"]
        if attribute["Key"] == "Domain"
    )
    domain["Values"] = ["Sales", "Customer"]

    assert _get_updated_attributes(flask_test_client, database_empty, user_data) == [
        ("Department", "Nonsense"),
        ("Domain", "Sales,Customer"),
        ("Employee", "True"),
    ]


def test_update_user_change_array_attribute(
    flask_test_client: FlaskClient, database_empty: Database
):
    user_data = _get_user_data(flask_test_client)
    domain = next(
        attribute
        for attribute in user_data[MOATIO_SCHEMA]["attributes"]
        if attribute["Key"] == "Domain"
    )
    domain["Values"] = ["Cows", "Customer"]

    assert _get_updated_attributes(flask_test_client, database_empty, user_data) == [
        ("Department", "Nonsense"),
        ("Domain", "Cows,Customer"),
        ("Employee", "True"),
    ]


def test_update_user_remove_array_attribute(
    flask_test_client: FlaskClient, database_empty: Database
):
    user_data = _get_user_data(flask_test_client)
    user_data[MOATIO_SCHEMA]["attributes"] = [
        attribute
        for attribute in user_data[MOATIO_SCHEMA]["attributes"]
        if attribute["Key"] != "Domain"
    ]

    assert _get_updated_attributes(flask_test_client, database_empty, user_data) == [
        ("Department", "Nonsense"),
        ("Employee", "True"),
    ]
