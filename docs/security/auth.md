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
The UI can require an OIDC login. It is off by default. APIs under `/api/` are unaffected and keep the auth
methods above.

### Roles in the UI
A user works as one of three roles at a time and can switch with the role menu at the top of every page.
Moat checks the chosen role on every request, not only in the menu.

| Role | Access |
|------|--------|
| viewer | Everything outside the Admin menu, no downloads |
| privileged | Viewer, plus CSV/bundle downloads and the Admin pages |
| administrator | Everything, including administrator-only actions |

* **With OIDC**, the user can choose between the roles their IdP grants, and starts with the lowest - viewer, when they have
  it - so higher access is a deliberate switch. The menu
  only appears when they have more than one.
* **Without OIDC** there is no login. Everyone starts as a viewer, and the menu offers all three roles; switching
  to privileged or administrator asks for the role key, which must match `oidc.role_key`. Without a key set,
  everyone stays a viewer.

```yaml
oidc.enabled: "false"
oidc.role_key: "$MOAT_ROLE_KEY"   # keep it in an environment variable, not in the file
```

The role key is shared, so it only keeps casual visitors out of the Admin pages and downloads; use OIDC to know
who did what.

Moat never asks for a password. A signed-out user is redirected straight to the IdP (`/login/sso`); if
they already have a session there (e.g. signed in to Microsoft 365 or the Okta dashboard) the IdP sends them
back signed in without a prompt, and otherwise the IdP asks them to sign in once. Logging out of Moat also
ends the IdP session and lands on Moat's sign-in page (`/login`), from where **Sign in with SSO** starts again.

One IdP is configured at a time; switching between Keycloak, Okta and Entra ID is a configuration change.

### The contract with the IdP
Moat's login is the same whichever IdP is behind it. Moat only uses the issuer's discovery document, the
ID token and the userinfo endpoint, and every IdP is set up to the same contract:

| | Value |
|---|---|
| Client | confidential web app, Authorization Code flow, with a client secret |
| Sign-in redirect URI | `https://<moat-host>/oidccallback` (the same value as `oidc.redirect_uri`) |
| Sign-out redirect URI | `https://<moat-host>/logout` |
| Scopes | `openid profile email` |
| Access | membership of the groups `moat-viewer`, `moat-privileged` and `moat-administrator` |
| Claim | a `groups` claim in the ID token listing the user's Moat groups by name (no path, no prefix); Entra ID: app roles in a `roles` claim |
| User name | `preferred_username` (falls back to `sub`) |

So moving between Okta and Keycloak only changes `oidc.issuer`, `oidc.client_id` and `oidc.client_secret`;
Entra ID also sets `oidc.role_claim: roles` (see below).

```yaml
oidc.enabled: "true"
oidc.issuer: https://idp.example.com/realms/moat
oidc.client_id: moat-client
oidc.client_secret: "$OIDC_CLIENT_SECRET"
oidc.redirect_uri: https://moat.example.com/oidccallback  # must be registered with the IdP
oidc.scopes: openid profile email
oidc.role_claim: groups         # ID token / userinfo claim listing the user's groups
oidc.viewer_role: moat-viewer
oidc.privileged_role: moat-privileged
oidc.administrator_role: moat-administrator
```

The groups `moat-viewer`, `moat-privileged` and `moat-administrator` grant the roles above. A user in several
groups starts with the lowest and can switch between them. A user in none of them is refused with a 403.
The IdP must be reachable when Moat starts, because its discovery document is fetched at startup.
Claims from the ID token and userinfo are merged, so the `groups` claim can come from either.

Filter the `groups` claim to Moat's groups: the tokens are kept in the session cookie, and a user in hundreds
of groups can push it past the browser's 4 KB cookie limit.

### Okta
Okta's free Integrator plan (https://developer.okta.com/signup/) is enough to try this.

1. **Directory > Groups**: create `moat-viewer`, `moat-privileged` and `moat-administrator`, and add users.
2. **Applications > Create App Integration**: **OIDC - OpenID Connect**, **Web Application**.
    * Grant type: Authorization Code
    * Sign-in redirect URI: `https://moat.example.com/oidccallback`
    * Sign-out redirect URI: `https://moat.example.com/logout`
    * Assignments: the three Moat groups
3. Put the groups in a `groups` claim on the `default` authorization server
   (**Security > API > Authorization Servers > default**); the app's **Sign On** tab has no groups filter on
   newer orgs:
    * **Scopes**: add a `groups` scope, and set `oidc.scopes: openid profile email groups`
    * **Claims**: add `groups`, *Include in token type* **ID Token, Always**, value type **Groups**, filter
      *Matches regex* `moat-.*`
    * **Access Policies**: a policy covering the app, with a rule allowing **Authorization Code**
4. Set `oidc.issuer` to `https://<org>.okta.com/oauth2/default`, exactly as the server's discovery document shows
   it, and `oidc.client_id` / `oidc.client_secret` to the app's credentials.

[OIDC](../oidc.md) walks through this step by step, with troubleshooting.

Okta's sign-in page is branded in Okta (**Customizations > Brands**), not by Moat.

### Microsoft Entra ID (Azure AD)
Entra ID puts group object ids, not names, in the `groups` claim, so Moat's access is given through
**app roles** instead, which Entra sends by name in a `roles` claim.

1. **App registrations > New registration**, single tenant.
    * Redirect URIs: platform **Web**, `https://moat.example.com/oidccallback` and
      `https://moat.example.com/logout` (Entra only returns to a registered URI after logout)
    * **Certificates & secrets**: create a client secret
2. **App roles**: create `moat-viewer`, `moat-privileged` and `moat-administrator` (allowed member types
   **Users/Groups**; the *Value* is what Moat matches).
3. **Enterprise applications > Moat > Users and groups**: assign users or groups to the app roles. Turn on
   **Assignment required** under *Properties* so only assigned users can sign in.
4. Configure Moat:

```yaml
oidc.issuer: https://login.microsoftonline.com/<tenant-id>/v2.0   # the tenant id, not /common
oidc.client_id: <application (client) id>
oidc.client_secret: "$OIDC_CLIENT_SECRET"
oidc.role_claim: roles
```

Staff signed in to Microsoft 365 on the same browser go straight through. Entra's *Seamless SSO* or
Windows/macOS platform SSO removes the prompt on managed devices too; that is set up in Entra, not in Moat.

### Keycloak
1. Create the groups `moat-viewer`, `moat-privileged` and `moat-administrator` and add users.
2. Create an OpenID Connect client with **Client authentication** on and the **Standard flow**, with the
   sign-in redirect URI as a *Valid redirect URI* and the sign-out one as a *Valid post logout redirect URI*.
3. On the client's dedicated scope add a **Group Membership** mapper: *Token Claim Name* `groups`,
   *Full group path* **off**, *Add to ID token* and *Add to userinfo* **on**.
4. Set `oidc.issuer` to `https://<keycloak-host>/realms/<realm>`, and `oidc.client_id` / `oidc.client_secret`
   to the client's credentials.

### Running locally
One script per IdP runs the UI from the repo on a fresh database. Stop anything on port 8000 first, then open
http://127.0.0.1:8000 (not localhost: the login cookie is set on the redirect URI's host).

| IdP | Command |
|---|---|
| Keycloak | `./scripts/run_local_keycloak.sh`, then log in as `bob` (viewer), `alice` (privileged) or `demo` (administrator) |
| Okta | `OIDC_ISSUER=https://<org>.okta.com/oauth2/default OIDC_CLIENT_ID=... OIDC_CLIENT_SECRET=... ./scripts/run_local_okta.sh` |

For Okta, register `http://127.0.0.1:8000/oidccallback` and `http://127.0.0.1:8000/logout` with the
app as above. The Keycloak dev realm `docker/keycloak/moat_realm.json` is already set up to the contract; its
login theme in `docker/keycloak/themes/moat` is for local development only.
