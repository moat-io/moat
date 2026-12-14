from app_config import AppConfigModelBase


class OidcConfig(AppConfigModelBase):
    CONFIG_PREFIX: str = "oidc"
    enabled: bool = False
    issuer: str = None
    client_id: str = None
    client_secret: str = None
    redirect_uri: str = "http://127.0.0.1:8000/oidccallback"
    # space separated; profile gives preferred_username, which Okta leaves out without it
    scopes: str = "openid profile email"
    # ID token / userinfo claim holding the user's roles or groups (a list or a single string)
    role_claim: str = "roles"
    viewer_role: str = "moat-viewer"
    privileged_role: str = "moat-privileged"
    administrator_role: str = "moat-administrator"
