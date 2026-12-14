import time

import pytest
from auth import OidcConfig, Role, init_ui_auth, required_role, role_from_claims
from auth.src import ui_auth
from flask import Flask
from flask_pyoidc.provider_configuration import ProviderConfiguration, ProviderMetadata


def _config(enabled: bool = True) -> OidcConfig:
    config = OidcConfig()
    config.enabled = enabled
    config.issuer = "https://idp.example.com"
    config.client_id = "moat-client"
    config.client_secret = "secret"
    return config


def _app(monkeypatch, enabled: bool = True) -> Flask:
    monkeypatch.setattr(OidcConfig, "load", classmethod(lambda cls: _config(enabled)))
    # static metadata so init_app does not fetch the IdP's discovery document
    monkeypatch.setattr(
        ui_auth,
        "ProviderConfiguration",
        lambda issuer, **kwargs: ProviderConfiguration(
            provider_metadata=ProviderMetadata(
                issuer=issuer,
                authorization_endpoint=f"{issuer}/auth",
                jwks_uri=f"{issuer}/certs",
            ),
            **kwargs,
        ),
    )
    app = Flask(__name__)
    app.secret_key = "test"
    for path in ["/", "/principals/", "/principals/download", "/acls/", "/api/v1/x", "/healthz/"]:
        app.add_url_rule(path, path, lambda: "ok")
    init_ui_auth(app)
    return app


def _login(client, roles) -> None:
    with client.session_transaction() as session:
        session["current_provider"] = "default"
        session["last_authenticated"] = time.time()
        session["id_token"] = {"sub": "1", "preferred_username": "alice", "roles": roles}


@pytest.mark.parametrize(
    "path, role",
    [
        ("/", Role.VIEWER),
        ("/principals/", Role.VIEWER),
        ("/policies/abc/detail-modal", Role.VIEWER),
        ("/principals/download", Role.PRIVILEGED),
        ("/resources/download", Role.PRIVILEGED),
        ("/acls/", Role.PRIVILEGED),
        ("/bundles/3/download", Role.PRIVILEGED),
        ("/workflows/runs/1/steps", Role.PRIVILEGED),
    ],
)
def test_required_role(path, role):
    assert required_role(path) == role


@pytest.mark.parametrize(
    "claim, role",
    [
        (["moat-viewer"], Role.VIEWER),
        ("moat-privileged", Role.PRIVILEGED),
        (["moat-viewer", "moat-administrator", "other"], Role.ADMINISTRATOR),
        (["other"], None),
        (None, None),
    ],
)
def test_role_from_claims(claim, role):
    assert role_from_claims({"roles": claim}, _config()) == role


@pytest.mark.parametrize(
    "path, expected",
    [("/principals/?a=1", "/principals/?a=1"), ("//evil.com", "/"), ("https://evil.com", "/"), (None, "/")],
)
def test_safe_next(path, expected):
    assert ui_auth._safe_next(path) == expected


def test_disabled_has_no_login(monkeypatch):
    client = _app(monkeypatch, enabled=False).test_client()
    assert client.get("/principals/download").status_code == 200
    assert client.get("/login").status_code == 404


def test_unauthenticated_redirects_to_login(monkeypatch):
    client = _app(monkeypatch).test_client()

    response = client.get("/principals/?q=1")
    assert response.status_code == 302
    assert response.headers["Location"] == "/login"
    with client.session_transaction() as session:
        assert session["next"] == "/principals/?q=1"

    htmx = client.get("/principals/", headers={"HX-Request": "true", "HX-Current-URL": "http://h/acls/?x=1"})
    assert htmx.status_code == 401
    assert htmx.headers["HX-Redirect"] == "/login"
    with client.session_transaction() as session:
        assert session["next"] == "/acls/?x=1"


def test_login_requests_configured_scopes(monkeypatch):
    response = _app(monkeypatch).test_client().get("/login")

    assert response.status_code == 302
    assert response.headers["Location"].startswith("https://idp.example.com/auth?")
    assert "scope=openid+profile+email" in response.headers["Location"]


def test_public_paths_skip_login(monkeypatch):
    client = _app(monkeypatch).test_client()
    assert client.get("/api/v1/x").status_code == 200
    assert client.get("/healthz/").status_code == 200


@pytest.mark.parametrize(
    "roles, allowed",
    [
        (["moat-viewer"], {"/principals/"}),
        (["moat-privileged"], {"/principals/", "/principals/download", "/acls/"}),
        (["moat-administrator"], {"/principals/", "/principals/download", "/acls/"}),
        (["unrelated"], set()),
    ],
)
def test_role_access(monkeypatch, roles, allowed):
    client = _app(monkeypatch).test_client()
    _login(client, roles)
    for path in ["/principals/", "/principals/download", "/acls/"]:
        assert client.get(path).status_code == (200 if path in allowed else 403), path
