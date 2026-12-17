import json
import os
import time

import pytest
from auth import OidcConfig, Role, init_ui_auth, required_role, roles_from_claims
from auth.src import ui_auth
from flask import Flask, render_template
from flask_pyoidc.provider_configuration import ProviderConfiguration, ProviderMetadata


def _config(enabled: bool = True, role_key: str | None = None) -> OidcConfig:
    config = OidcConfig()
    config.enabled = enabled
    config.role_key = role_key
    config.issuer = "https://idp.example.com"
    config.client_id = "moat-client"
    config.client_secret = "secret"
    return config


def _app(monkeypatch, enabled: bool = True, role_key: str | None = None) -> Flask:
    monkeypatch.setattr(OidcConfig, "load", classmethod(lambda cls: _config(enabled, role_key)))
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
    app = Flask(__name__, template_folder=os.path.join(os.path.dirname(__file__), "../../../ui/templates"))
    app.secret_key = "test"
    for path in ["/", "/principals/", "/principals/download", "/acls/", "/api/v1/x", "/healthz/"]:
        app.add_url_rule(path, path, lambda: "ok")
    init_ui_auth(app)
    return app


def _login(client, roles, refreshed_seconds_ago: float | None = None) -> None:
    with client.session_transaction() as session:
        session["current_provider"] = "default"
        session["last_authenticated"] = time.time()
        if refreshed_seconds_ago is not None:
            session["last_session_refresh"] = time.time() - refreshed_seconds_ago
        session["id_token"] = {"sub": "1", "preferred_username": "alice", "groups": roles}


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
    "claim, roles",
    [
        (["moat-viewer"], {Role.VIEWER}),
        ("moat-privileged", {Role.PRIVILEGED}),
        (["moat-viewer", "moat-administrator", "other"], {Role.VIEWER, Role.ADMINISTRATOR}),
        (["other"], set()),
        (None, set()),
    ],
)
def test_roles_from_claims(claim, roles):
    assert roles_from_claims({"groups": claim}, _config()) == roles


def test_roles_from_claims_reads_every_configured_claim():
    # Entra ID sends app roles in roles, and its groups claim holds object ids that match nothing
    claims = {"groups": ["3f2a6c1e-0000-0000-0000-000000000000"], "roles": ["moat-privileged"]}
    assert roles_from_claims(claims, _config()) == {Role.PRIVILEGED}
    assert roles_from_claims({"groups": ["moat-viewer"], "roles": ["moat-administrator"]}, _config()) == {
        Role.VIEWER,
        Role.ADMINISTRATOR,
    }


@pytest.mark.parametrize(
    "path, expected",
    [("/principals/?a=1", "/principals/?a=1"), ("//evil.com", "/"), ("https://evil.com", "/"), (None, "/")],
)
def test_safe_next(path, expected):
    assert ui_auth._safe_next(path) == expected


def test_disabled_has_no_login_and_starts_as_viewer(monkeypatch):
    client = _app(monkeypatch, enabled=False).test_client()
    assert client.get("/login").status_code == 404
    assert client.get("/principals/").status_code == 200
    assert client.get("/principals/download").status_code == 403


def test_disabled_without_role_key_never_leaves_viewer(monkeypatch):
    for role_key in (None, ""):
        client = _app(monkeypatch, enabled=False, role_key=role_key).test_client()
        assert client.post("/role", data={"role": "ADMINISTRATOR", "key": ""}).status_code == 403
        assert client.get("/acls/").status_code == 403


def test_disabled_role_key_unlocks_higher_roles(monkeypatch):
    client = _app(monkeypatch, enabled=False, role_key="s3cret").test_client()

    assert client.post("/role", data={"role": "PRIVILEGED", "key": "wrong"}).status_code == 403
    assert client.post("/role", data={"role": "PRIVILEGED"}).status_code == 403
    assert client.get("/principals/download").status_code == 403

    response = client.post("/role", data={"role": "PRIVILEGED", "key": "s3cret", "next": "/acls/"})
    assert response.status_code == 302
    assert response.headers["Location"] == "/acls/"
    assert client.get("/principals/download").status_code == 200

    # back down needs no key
    assert client.post("/role", data={"role": "VIEWER"}).status_code == 302
    assert client.get("/principals/download").status_code == 403


def test_unauthenticated_redirects_straight_to_the_idp(monkeypatch):
    client = _app(monkeypatch).test_client()

    response = client.get("/principals/?q=1")
    assert response.status_code == 302
    assert response.headers["Location"] == "/login/sso"
    with client.session_transaction() as session:
        assert session["next"] == "/principals/?q=1"

    htmx = client.get("/principals/", headers={"HX-Request": "true", "HX-Current-URL": "http://h/acls/?x=1"})
    assert htmx.status_code == 401
    assert htmx.headers["HX-Redirect"] == "/login/sso"
    with client.session_transaction() as session:
        assert session["next"] == "/acls/?x=1"


def test_login_page_offers_sso_without_redirecting(monkeypatch):
    response = _app(monkeypatch).test_client().get("/login")

    assert response.status_code == 200
    assert b'href="/login/sso"' in response.data


def test_login_page_sends_signed_in_users_on(monkeypatch):
    client = _app(monkeypatch).test_client()
    _login(client, ["moat-viewer"])
    with client.session_transaction() as session:
        session["next"] = "/principals/"

    response = client.get("/login")
    assert response.status_code == 302
    assert response.headers["Location"] == "/principals/"


def test_login_requests_configured_scopes(monkeypatch):
    response = _app(monkeypatch).test_client().get("/login/sso")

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


def test_oidc_user_starts_with_lowest_role_and_can_switch_between_theirs(monkeypatch):
    client = _app(monkeypatch).test_client()
    _login(client, ["moat-viewer", "moat-privileged"])
    assert client.get("/acls/").status_code == 403

    assert client.post("/role", data={"role": "PRIVILEGED", "next": "//evil.com"}).headers["Location"] == "/"
    assert client.get("/acls/").status_code == 200
    assert client.post("/role", data={"role": "VIEWER"}).status_code == 302
    assert client.get("/acls/").status_code == 403

    # a role the IdP does not grant, even with a key
    assert client.post("/role", data={"role": "ADMINISTRATOR", "key": "anything"}).status_code == 403
    assert client.post("/role", data={"role": "PRIVILEGED"}).status_code == 302
    assert client.get("/acls/").status_code == 200


def test_oidc_selected_role_lapses_when_the_idp_takes_it_away(monkeypatch):
    client = _app(monkeypatch).test_client()
    _login(client, ["moat-viewer", "moat-privileged"])
    client.post("/role", data={"role": "PRIVILEGED"})
    _login(client, ["moat-viewer"])
    assert client.get("/acls/").status_code == 403


def test_oidc_callback_is_left_to_flask_pyoidc(monkeypatch):
    # no Moat role check on the callback: it runs before the user has a session
    app = _app(monkeypatch)
    app.testing = True  # let an exception in a before_request hook fail the test instead of becoming a 500
    response = app.test_client().get("/oidccallback")
    assert "/login/sso" not in response.headers.get("Location", "")


def test_user_without_moat_role_is_refused_without_a_role_label(monkeypatch):
    app = _app(monkeypatch)
    logged: list[str] = []
    monkeypatch.setattr(ui_auth.logger, "info", logged.append)
    # Moat's own error page, as app.create_app renders it
    app.register_error_handler(
        403, lambda e: (render_template("views/error.html", code=403, title="Access denied", description=e.description), 403)
    )
    client = app.test_client()
    _login(client, ["Everyone"])

    response = client.get("/principals/")
    assert b"Signed in as" in response.data
    assert response.status_code == 403
    assert b"(viewer)" not in response.data
    assert b"Back to Moat" not in response.data
    assert "'groups': ['Everyone']" in logged[-1]


def test_signed_in_user_is_rechecked_silently_once_the_refresh_interval_passes(monkeypatch):
    client = _app(monkeypatch).test_client()
    _login(client, ["moat-viewer"], refreshed_seconds_ago=60)
    assert client.get("/principals/").status_code == 200

    _login(client, ["moat-viewer"], refreshed_seconds_ago=901)
    response = client.get("/principals/?q=1")
    assert response.headers["Location"] == "/login/sso"
    with client.session_transaction() as session:
        assert session["next"] == "/principals/?q=1"

    silent = client.get("/login/sso")
    assert silent.headers["Location"].startswith("https://idp.example.com/auth?")
    assert "prompt=none" in silent.headers["Location"]


def _callback_with_error(client, error: str):
    # the silent re-check's answer when the IdP will not sign the user in without a prompt
    client.get("/login/sso")
    with client.session_transaction() as session:
        state = json.loads(session["auth_request"])["state"]
    return client.get(f"/oidccallback?error={error}&error_description=why&state={state}")


def test_ended_idp_session_starts_an_ordinary_sign_in(monkeypatch):
    client = _app(monkeypatch).test_client()
    _login(client, ["moat-viewer"], refreshed_seconds_ago=901)
    client.get("/principals/")

    response = _callback_with_error(client, "login_required")
    assert response.headers["Location"] == "/login/sso"
    with client.session_transaction() as session:
        assert "last_authenticated" not in session
        assert session["next"] == "/principals/"
    assert "prompt=none" not in client.get("/login/sso").headers["Location"]


def test_other_idp_errors_are_shown(monkeypatch):
    client = _app(monkeypatch).test_client()
    response = _callback_with_error(client, "access_denied")
    assert response.status_code == 401


def test_oidc_user_without_viewer_starts_with_their_lowest_role(monkeypatch):
    client = _app(monkeypatch).test_client()
    _login(client, ["moat-privileged", "moat-administrator"])
    assert client.get("/acls/").status_code == 200
    # viewer was never granted, so it cannot be picked either
    assert client.post("/role", data={"role": "VIEWER"}).status_code == 403


def test_logout_forgets_the_role_choice(monkeypatch):
    client = _app(monkeypatch).test_client()
    _login(client, ["moat-viewer", "moat-privileged"])
    client.post("/role", data={"role": "PRIVILEGED"})
    assert client.get("/acls/").status_code == 200

    client.get("/logout")
    with client.session_transaction() as session:
        assert ui_auth.SESSION_ROLE not in session

    # the next sign-in, even by the same user, starts as a viewer again
    _login(client, ["moat-viewer", "moat-privileged"])
    assert client.get("/acls/").status_code == 403
