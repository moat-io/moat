"""
OIDC login and role-based access for the UI views.

APIs under /api/ keep their own bearer-token authentication (apis.common.authenticate)
and are never redirected to a login page.

A user works as one role at a time. With OIDC, they can switch between the roles their
IdP grants and start with the lowest (viewer, when they have it). Without OIDC, there is no login: everyone starts
as a viewer and can switch to privileged or administrator with `oidc.role_key`.
"""

import hmac
from enum import IntEnum
from urllib.parse import urlsplit

from app_logger import Logger, get_logger
from flask import Flask, abort, g, redirect, render_template, request, session, url_for
from flask_pyoidc import OIDCAuthentication
from flask_pyoidc.provider_configuration import ClientMetadata, ProviderConfiguration
from flask_pyoidc.user_session import UserSession

from .oidc_config import OidcConfig

logger: Logger = get_logger("auth.ui_auth")

PROVIDER_NAME: str = "default"
# errors from a silent (prompt=none) re-check that only mean the IdP wants the user to sign in again
SIGN_IN_AGAIN_ERRORS: set = {"login_required", "interaction_required", "consent_required", "account_selection_required"}
PUBLIC_PATH_PREFIXES: tuple = ("/api/", "/healthz")
PUBLIC_ENDPOINTS: set = {"static", "login", "login_sso", "logout"}
SESSION_ROLE: str = "moat_role"
ADMIN_PATH_PREFIXES: tuple = ("/acls/", "/etags/", "/bundles/", "/workflows/")


class Role(IntEnum):
    VIEWER = 1
    PRIVILEGED = 2
    ADMINISTRATOR = 3


def required_role(path: str) -> Role:
    # administrator-only actions (e.g. a future workflow rerun) get their own check above this
    if path.endswith("/download") or path.startswith(ADMIN_PATH_PREFIXES):
        return Role.PRIVILEGED
    return Role.VIEWER


def roles_from_claims(claims: dict, config: OidcConfig) -> set[Role]:
    """The Moat roles granted by the configured claims; empty if the user has none."""
    values: set = set()
    for claim in config.role_claim.split():
        value = claims.get(claim) or []
        values |= {value} if isinstance(value, str) else set(value)
    return {
        role
        for role, name in (
            (Role.VIEWER, config.viewer_role),
            (Role.PRIVILEGED, config.privileged_role),
            (Role.ADMINISTRATOR, config.administrator_role),
        )
        if name in values
    }


def _selected_role(available: set[Role], default: Role) -> Role:
    # the session is signed, so a role in it was chosen through select_role
    chosen: Role | None = Role.__members__.get(session.get(SESSION_ROLE, ""))
    return chosen if chosen in available else default


def _safe_next(path: str | None) -> str:
    # only same-site paths; "//host" would be an open redirect
    return path if path and path.startswith("/") and not path.startswith("//") else "/"


def init_ui_auth(flask_app: Flask) -> None:
    config: OidcConfig = OidcConfig.load()
    callback_path: str = urlsplit(config.redirect_uri).path

    @flask_app.context_processor
    def inject_user() -> dict:
        return {
            "Role": Role,
            "oidc_enabled": config.enabled,
            "role_key_set": bool(config.role_key),
            "user_name": g.get("user_name"),
            "user_role": g.get("user_role", Role.VIEWER),
            "user_roles": g.get("user_roles", {Role.VIEWER}),
        }

    @flask_app.route("/role", methods=["POST"])
    def select_role():
        role: Role | None = Role.__members__.get(request.form.get("role", ""))
        if role not in g.user_roles:
            abort(403, description="Your account does not have that role.")
        if (
            not config.enabled
            and role > Role.VIEWER
            and not hmac.compare_digest(request.form.get("key", "").encode(), config.role_key.encode())
        ):
            logger.info(f"Wrong role key for {role.name}")
            abort(403, description=f"That key does not unlock the {role.name.lower()} role.")
        session[SESSION_ROLE] = role.name
        return redirect(_safe_next(request.form.get("next")))

    @flask_app.before_request
    def require_role():
        if (
            request.path.startswith(PUBLIC_PATH_PREFIXES)
            or request.endpoint in PUBLIC_ENDPOINTS
            or (config.enabled and request.path == callback_path)
        ):
            return None
        if config.enabled:
            # a response when it redirects to the IdP; it aborts for a user without a Moat role
            if (response := require_login()) is not None:
                return response
            # least privilege first: higher roles are a deliberate switch in the role menu
            default: Role = min(g.user_roles)
        else:
            # an empty key (e.g. an unset $ENV_VAR) unlocks nothing
            g.user_roles = set(Role) if config.role_key else {Role.VIEWER}
            default = Role.VIEWER

        g.user_role = _selected_role(g.user_roles, default)
        if g.user_role < required_role(request.path):
            logger.info(f"{g.get('user_name')} ({g.user_role.name}) denied {request.path}")
            abort(
                403,
                description="Your current role does not include this page. Switch role at the top of the page "
                "if you have another, or ask a Moat administrator.",
            )
        return None

    if not config.enabled:
        logger.info("OIDC is disabled - no login; privileged and administrator need oidc.role_key")
        return

    flask_app.config["OIDC_REDIRECT_URI"] = config.redirect_uri
    oidc: OIDCAuthentication = OIDCAuthentication(
        {
            PROVIDER_NAME: ProviderConfiguration(
                issuer=config.issuer,
                client_metadata=ClientMetadata(
                    client_id=config.client_id, client_secret=config.client_secret
                ),
                auth_request_params={"scope": config.scopes.split()},
                # 0 would mean "always", re-checking on every request
                session_refresh_interval_seconds=config.session_refresh_seconds or None,
            )
        }
    )
    oidc.init_app(flask_app)

    @oidc.error_view
    def oidc_error(error: str | None = None, error_description: str | None = None):
        if error in SIGN_IN_AGAIN_ERRORS:
            # the IdP session has ended; keep "next" and start an ordinary sign-in
            UserSession(session, PROVIDER_NAME).clear()
            session.pop(SESSION_ROLE, None)
            return redirect(url_for("login_sso"))
        logger.info(f"Sign-in failed at the IdP: {error} {error_description}")
        abort(401, description=f"Sign-in failed at the identity provider: {error_description or error}")

    @flask_app.route("/login")
    def login():
        # where logout lands: sending a signed-out user straight back to the IdP would only show its password form
        if UserSession(session, PROVIDER_NAME).is_authenticated():
            return redirect(_safe_next(session.pop("next", None)))
        return render_template("views/login.html")

    @flask_app.route("/login/sso")
    @oidc.oidc_auth(PROVIDER_NAME)
    def login_sso():
        return redirect(_safe_next(session.pop("next", None)))

    @flask_app.route("/logout")
    @oidc.oidc_logout
    def logout():
        return redirect(url_for("login"))

    @flask_app.before_request
    def forget_role_on_logout():
        # the role menu's choice belongs to one sign-in; the next one, maybe another user's, starts with the default
        if request.endpoint == "logout":
            session.pop(SESSION_ROLE, None)

    def require_login():
        user_session: UserSession = UserSession(session, PROVIDER_NAME)
        # or due a re-check: /login/sso asks the IdP silently, so group changes there reach Moat
        if not user_session.is_authenticated() or user_session.should_refresh(config.session_refresh_seconds or None):
            if request.headers.get("HX-Request") == "true":
                # an htmx fragment cannot follow a redirect to the IdP, so reload the whole page
                current = urlsplit(request.headers.get("HX-Current-URL", "/"))
                session["next"] = current.path + (f"?{current.query}" if current.query else "")
                return "", 401, {"HX-Redirect": url_for("login_sso")}
            session["next"] = request.full_path.rstrip("?")
            # straight to the IdP: with a session there the user is back signed in without a prompt
            return redirect(url_for("login_sso"))

        claims: dict = (user_session.userinfo or {}) | (user_session.id_token or {})
        g.user_name = claims.get("preferred_username") or claims.get("sub")
        g.user_roles = roles_from_claims(claims, config)

        if not g.user_roles:
            # names only, plus the role claims' values: enough to see a missing or misnamed groups claim
            logger.info(
                f"{g.user_name} has no Moat role in claims {config.role_claim}: "
                f"{ {name: claims.get(name) for name in config.role_claim.split()} }; token has claims {sorted(claims)}"
            )
            abort(
                403,
                description="You are signed in, but your account has not been given access to Moat. "
                f"Ask a Moat administrator to grant you one of the roles {config.viewer_role}, "
                f"{config.privileged_role} or {config.administrator_role}.",
            )
        return None
