# Authentication & Authorization
Moat APIs support three authentication methods: `none`, `api-key` or `oauth2`.
Each API can support a separate authentication method

## Configuration
Configuration values take the form `api.<resource-name>.<config-parameter>`

```yaml
# examples of auth methods per API
api.healthcheck.auth_method: none # disables authentication on a resource
api.opa.auth_method: api-key
api.resources.auth_method: oauth2
```

## API Key Authentication
This method uses a pre-shared API key for authentication.
Each request is authenticated if the supplied `Bearer` token matches that stored in the config

### Configuration
```yaml
api.bundle.api-key: 6c0cbf5029aed0af395ac4b864c6b095
```

### Usage
When making API requests, include the API key in the HTTP header:

```bash
curl -X GET https://your-moat-instance/api/endpoint \
  -H "Authorization: Bearer 6c0cbf5029aed0af395ac4b864c6b095"
```

## OAuth2 Authentication
For more robust authentication, Moat supports OAuth2 authentication using the client credentials flow.
In this scenario, moat is acting as a `resource server` with an external `authorisation server` (e.g Keycloak, Okta)

### Configuration
```yaml
# OAuth2 authentication configuration
api.resources.auth_method: oauth2
api.resources.oauth2_issuer: https://<issuer-domain>/oauth2/<auth-server-id>
api.resources.oauth2_audience: <audience>
api.resources.oauth2_algorithms: RS256
api.resources.oauth2_jwks_uri: http://<issuer-domain>/.../certs
api.resources.oauth2_read_scope: resource_read
api.resources.oauth2_write_scope: resource_write
```

### Scopes
For all REST apis, the client requires the `api.<resource>.oauth2_read_scope` to allow `GET` requests, and 
`api.<resource>.oauth2_write_scope` for `POST, PUT, DELETE`.

Scope values are up to the implementation, provided the value of `api.<resource>.oauth2_read_scope` is on the access token,
then authorisation will be granted.

### Client Credentials Flow
The client credentials flow is designed for server-to-server authentication where a client application requests an access token using its client credentials.

#### Steps:
1. The client application authenticates with the OAuth2 provider using its client ID and client secret.
2. The client requests an access token from the authorization server's token endpoint.
3. The authorization server authenticates the client and issues an access token.
4. The client uses the access token to authenticate requests to the Moat API.
5. The moat API validates the token against the authorization server 

## UI Login (OIDC)
The UI can require an OIDC login. It is off by default: with `oidc.enabled: "false"` there is no login page
and every user has full access. APIs under `/api/` are unaffected and keep the auth methods above.

```yaml
oidc.enabled: "true"
oidc.issuer: https://idp.example.com/realms/moat
oidc.client_id: moat-client
oidc.client_secret: "$OIDC_CLIENT_SECRET"
oidc.redirect_uri: https://moat.example.com/oidccallback  # must be registered with the IdP
oidc.scopes: openid profile email
oidc.role_claim: roles          # ID token / userinfo claim holding the user's roles or groups
oidc.viewer_role: moat-viewer
oidc.privileged_role: moat-privileged
oidc.administrator_role: moat-administrator
```

| Role | Access |
|------|--------|
| viewer | Everything outside the Admin menu, no downloads |
| privileged | Viewer, plus CSV/bundle downloads and the Admin pages |
| administrator | Everything, including administrator-only actions |

A user with several roles gets the highest one. A user with none of them is refused with a 403.
The IdP must be reachable when Moat starts, because its discovery document is fetched at startup.

Any OIDC provider works: Moat only uses the issuer's discovery document, the ID token and the userinfo
endpoint. Claims from the ID token and userinfo are merged, so the role claim can come from either.

### Okta
1. In the Okta admin console create an app integration: **OIDC - OpenID Connect**, **Web Application**.
    * Grant type: Authorization Code
    * Sign-in redirect URI: `https://moat.example.com/oidccallback` (the same value as `oidc.redirect_uri`)
    * Sign-out redirect URI: `https://moat.example.com/logout` - Okta redirects back here after logging the user out
    * Assign the groups whose members may use Moat
2. Create three groups, e.g. `moat-viewer`, `moat-privileged` and `moat-administrator`, and add users to them.
3. Put the groups in a `groups` claim:
    * Org authorization server (issuer `https://<org>.okta.com`): on the app's **Sign On** tab set the
      **Groups claim filter** to `groups`, *Matches regex* `moat-.*`
    * Custom authorization server (issuer `https://<org>.okta.com/oauth2/<server-id>`, e.g. `/oauth2/default`):
      under **Security > API > Authorization Servers > Claims** add a claim named `groups`, *Include in token type*
      **ID Token, Always**, value type **Groups**, filter *Matches regex* `moat-.*`
4. Configure Moat with the app's client ID and secret:

```yaml
oidc.enabled: "true"
oidc.issuer: https://<org>.okta.com/oauth2/default
oidc.client_id: 0oa...
oidc.client_secret: "$OIDC_CLIENT_SECRET"
oidc.redirect_uri: https://moat.example.com/oidccallback
oidc.scopes: openid profile email
oidc.role_claim: groups
oidc.viewer_role: moat-viewer
oidc.privileged_role: moat-privileged
oidc.administrator_role: moat-administrator
```

The issuer must match the `iss` in Okta's tokens exactly, so use the authorization server's issuer URI as
shown in Okta. Filter the groups claim to Moat's groups: the tokens are kept in the session cookie, and a
user in hundreds of groups can push it past the browser's 4 KB cookie limit. Okta's sign-in page is branded
in Okta (**Customizations > Brands**), not by Moat; the Keycloak theme in `docker/keycloak/themes/moat` is for
local development only.

### Local development with Keycloak
To try it locally against the dev stack's Keycloak, stop anything on port 8000 and run
`./scripts/start_local_with_oidc.sh`, then open http://127.0.0.1:8000 and log in as `bob` (viewer),
`alice` (privileged) or `demo` (administrator).
