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
    # space separated ID token / userinfo claims listing the user's Moat groups or app roles (lists or single strings):
    # Okta and Keycloak send groups, Entra ID sends app roles, so the default suits all three
    role_claim: str = "groups roles"
    viewer_role: str = "moat-viewer"
    privileged_role: str = "moat-privileged"
    administrator_role: str = "moat-administrator"
    # how often a signed-in user's groups are re-read from the IdP, silently while their IdP session lasts; 0 never
    session_refresh_seconds: int = 900
    # without OIDC: the key that unlocks the privileged and administrator roles; unset leaves everyone a viewer
    role_key: str = None
