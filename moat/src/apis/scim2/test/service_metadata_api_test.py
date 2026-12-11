from flask.testing import FlaskClient

from apis.scim2.src.scim_api_config import api_config


def test_service_provider_config_uses_configured_url_prefix(
    flask_test_client: FlaskClient, monkeypatch
):
    registered_url_prefix = api_config.url_prefix
    monkeypatch.setattr(api_config, "scim_source", "identity-provider")

    response = flask_test_client.get(f"{registered_url_prefix}ServiceProviderConfig")

    assert response.status_code == 200
    assert response.json["meta"]["location"] == (
        "/api/scim/v2/identity-provider/ServiceProviderConfig"
    )


def test_resource_types_use_configured_url_prefix(
    flask_test_client: FlaskClient, monkeypatch
):
    registered_url_prefix = api_config.url_prefix
    monkeypatch.setattr(api_config, "scim_source", "identity-provider")

    response = flask_test_client.get(f"{registered_url_prefix}ResourceTypes")

    assert response.status_code == 200
    user, group = response.json["Resources"]
    assert user["endpoint"] == "/api/scim/v2/identity-provider/Users"
    assert user["meta"]["location"] == (
        "/api/scim/v2/identity-provider/ResourceTypes/User"
    )
    assert group["endpoint"] == "/api/scim/v2/identity-provider/Groups"
    assert group["meta"]["location"] == (
        "/api/scim/v2/identity-provider/ResourceTypes/Group"
    )

    user_response = flask_test_client.get(f"{registered_url_prefix}ResourceTypes/User")
    group_response = flask_test_client.get(
        f"{registered_url_prefix}ResourceTypes/Group"
    )
    assert user_response.json["endpoint"] == user["endpoint"]
    assert user_response.json["meta"]["location"] == user["meta"]["location"]
    assert group_response.json["endpoint"] == group["endpoint"]
    assert group_response.json["meta"]["location"] == group["meta"]["location"]
