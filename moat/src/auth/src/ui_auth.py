"""
OIDC login and role-based access for the UI views.

APIs under /api/ keep their own bearer-token authentication (apis.common.authenticate)
and are never redirected to a login page. With `oidc.enabled: false` none of this is
registered and every UI user is treated as an administrator.
"""

from enum import IntEnum
from urllib.parse import urlsplit

from app_logger import Logger, get_logger
from flask import Flask, abort, g, redirect, request, session, url_for
from flask_pyoidc import OIDCAuthentication
from flask_pyoidc.provider_configuration import ClientMetadata, ProviderConfiguration
from flask_pyoidc.user_session import UserSession

from .oidc_config import OidcConfig

logger: Logger = get_logger("auth.ui_auth")

PROVIDER_NAME: str = "default"
PUBLIC_PATH_PREFIXES: tuple = ("/api/", "/healthz")
PUBLIC_ENDPOINTS: set = {"static", "login", "logout"}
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


def role_from_claims(claims: dict, config: OidcConfig) -> Role | None:
    """Highest Moat role granted by the configured claim, or None if the user has none."""
    values = claims.get(config.role_claim) or []
    values = {values} if isinstance(values, str) else set(values)
    granted: list[Role] = [
        role
        for role, name in (
            (Role.VIEWER, config.viewer_role),
            (Role.PRIVILEGED, config.privileged_role),
            (Role.ADMINISTRATOR, config.administrator_role),
        )
        if name in values
    ]
    return max(granted, default=None)


def _safe_next(path: str | None) -> str:
    # only same-site paths; "//host" would be an open redirect
    return path if path and path.startswith("/") and not path.startswith("//") else "/"


def init_ui_auth(flask_app: Flask) -> None:
    config: OidcConfig = OidcConfig.load()

    @flask_app.context_processor
    def inject_user() -> dict:
        return {
            "Role": Role,
            "oidc_enabled": config.enabled,
            "user_name": g.get("user_name"),
            "user_role": g.get("user_role", Role.VIEWER) if config.enabled else Role.ADMINISTRATOR,
        }

    if not config.enabled:
        logger.info("OIDC is disabled - the UI is open to everyone")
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
            )
        }
    )
    oidc.init_app(flask_app)
    callback_path: str = urlsplit(config.redirect_uri).path

    @flask_app.route("/login")
    @oidc.oidc_auth(PROVIDER_NAME)
    def login():
        return redirect(_safe_next(session.pop("next", None)))

    @flask_app.route("/logout")
    @oidc.oidc_logout
    def logout():
        return redirect("/")

    @flask_app.before_request
    def require_login():
        if (
            request.path.startswith(PUBLIC_PATH_PREFIXES)
            or request.path == callback_path
            or request.endpoint in PUBLIC_ENDPOINTS
        ):
            return None

        user_session: UserSession = UserSession(session, PROVIDER_NAME)
        if not user_session.is_authenticated():
            if request.headers.get("HX-Request") == "true":
                # an htmx fragment cannot follow a redirect to the IdP, so reload the whole page
                current = urlsplit(request.headers.get("HX-Current-URL", "/"))
                session["next"] = current.path + (f"?{current.query}" if current.query else "")
                return "", 401, {"HX-Redirect": url_for("login")}
            session["next"] = request.full_path.rstrip("?")
            return redirect(url_for("login"))

        claims: dict = (user_session.userinfo or {}) | (user_session.id_token or {})
        g.user_name = claims.get("preferred_username") or claims.get("sub")
        g.user_role = role_from_claims(claims, config)

        if g.user_role is None:
            logger.info(f"{g.user_name} has no Moat role in claim {config.role_claim}")
            abort(
                403,
                description="You are signed in, but your account has not been given access to Moat. "
                f"Ask a Moat administrator to grant you one of the roles {config.viewer_role}, "
                f"{config.privileged_role} or {config.administrator_role}.",
            )
        if g.user_role < required_role(request.path):
            logger.info(f"{g.user_name} ({g.user_role.name}) denied {request.path}")
            abort(
                403,
                description="Your role does not include this page. "
                "Ask a Moat administrator if you need access to it.",
            )
        return None
