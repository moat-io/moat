import json
from flask.testing import FlaskClient
from unittest.mock import patch

from database import Database
from models import PrincipalDbo


def test_get_users_with_pagination_empty(flask_test_client: FlaskClient):
    response = flask_test_client.get(
        f"/api/scim/v2/Users?startIndex=1&count=2",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.status_code == 200
    assert response.headers["Content-Type"] == "application/scim+json"

    assert response.json == {
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:ListResponse"],
        "totalResults": 0,
        "startIndex": 1,
        "itemsPerPage": 2,
        "Resources": [],
    }


def test_get_users_with_pagination(flask_test_client: FlaskClient):
    user_data = {
        "schemas": [
            "urn:ietf:params:scim:schemas:core:2.0:User",
            "urn:ietf:params:scim:schemas:extension:moatio:2.0:User",
        ],
        "userName": "alice.cooper",
        "name": {"givenName": "Alice", "familyName": "Cooper"},
        "email": "alice.cooper@moat.io",
        "active": True,
        "urn:ietf:params:scim:schemas:extension:moatio:2.0:User": {
            "attributes": [],
            "trinoUsername": "alice.cooper",
            "entraObjectId": "1234567890",
            "redshiftUsername": "alice.cooper",
        },
    }

    for i in range(0, 10):
        unique_user_data = user_data | {
            "externalId": f"alice.cooper.source.{i}",
            "userName": f"alice.cooper.{i}",
            "name": {"givenName": "Alice", "familyName": f"Cooper{i}"},
            "email": f"alice.cooper.{i}@moat.io",
        }
        response = flask_test_client.post(
            "/api/scim/v2/Users",
            data=json.dumps(unique_user_data),
            content_type="application/json",
            headers={"Authorization": "Bearer scim-token"},
        )
        assert response.status_code == 201


    response = flask_test_client.get(
        "/api/scim/v2/Users?startIndex=1&count=2",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.json["totalResults"] == 10
    assert response.json["startIndex"] == 1
    assert response.json["itemsPerPage"] == 2
    assert len(response.json["Resources"]) == 2

    response = flask_test_client.get(
        "/api/scim/v2/Users?startIndex=3&count=5",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.json["totalResults"] == 10
    assert response.json["startIndex"] == 3
    assert response.json["itemsPerPage"] == 5
    assert len(response.json["Resources"]) == 5

    response = flask_test_client.get(
        "/api/scim/v2/Users?startIndex=8&count=5",
        headers={"Authorization": "Bearer scim-token"},
    )

    assert response.json["totalResults"] == 10
    assert response.json["startIndex"] == 8
    assert response.json["itemsPerPage"] == 5
    assert len(response.json["Resources"]) == 3
