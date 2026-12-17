# OIDC
The UI login redirects straight to the identity provider; Moat never asks for a password. Each provider has a script
that runs the UI from the repo on a fresh database. Stop anything on port 8000 first, and always open
http://127.0.0.1:8000 (not `localhost`: the login cookie is set on the redirect URI's host).
See [UI Login (OIDC)](security/auth.md#ui-login-oidc) for the configuration.

## Keycloak (local)
1. Run `./scripts/run_local_keycloak.sh`. It starts the stack's `postgres` and `keycloak` if needed, loads the
   `moat-*` groups, demo users and `groups` claim mapper into the `moat` realm, then starts Moat. The Keycloak admin
   console is http://localhost:8080 (`admin` / `admin`).
2. Open http://127.0.0.1:8000 - you are sent straight to Keycloak. Log in as:

   | User | Password | Expect |
   |---|---|---|
   | `bob` | `admin` | viewer: no Admin menu, no download buttons |
   | `alice` | `admin` | privileged: downloads and the Admin pages |
   | `demo` | `demo` | administrator: everything |

3. Open Moat in a second tab: you are signed in without a prompt, because Keycloak already has your session.
4. Log out: you land on Moat's sign-in page, and **Sign in with SSO** goes back to Keycloak's login.
5. Optional: give `frank` (no Moat group) a password under **moat realm > Users** and log in - Moat refuses with a 403.

## Okta (free Integrator plan)
Okta puts the user's groups in the ID token through its `default` authorization server. The app's own **Sign On**
tab is not used: on newer orgs it has no groups claim filter.

### 1. Sign up
1. Sign up for the free **Integrator** plan at https://developer.okta.com/signup/. The 30-day trial at
   okta.com/free-trial works as well, but expires.
2. Activate the org from the email Okta sends ("Activate your Okta account", check spam). It contains your org URL,
   e.g. `https://integrator-1234567.okta.com`. Set a password and enroll **Okta Verify** - a second factor is
   required.
3. Sign in at the org URL and click **Admin** for the **Admin Console**.

### 2. Groups and test users
1. **Directory > Groups > Add group**: create `moat-viewer`, `moat-privileged` and `moat-administrator`.
2. **Directory > People > Add person**, one per group:
    * A free org only accepts emails on the domain you signed up with. Use plus-addresses
      (`you+bob@gmail.com`) or made-up addresses on your work domain (`moat-test-bob@company.com`); the mailbox
      does not need to exist.
    * **I will set password**, and untick **User must change password on first login**.
3. Open each group and **Assign people**. Group membership is what Moat reads: assigning a user to the app is not
   the same thing.

Testing alone works too: put yourself in one group, sign in, and move yourself to the next group between runs.

If Okta makes a test user enroll a second factor, enroll them in Okta Verify on your phone (it holds several
accounts), or add an authentication policy that needs only a password and assign it to the Moat app
(**Security > Authentication Policies**).

### 3. The app
**Applications > Applications > Create App Integration**: **OIDC - OpenID Connect**, **Web Application**.

* Grant type: **Authorization Code**
* Sign-in redirect URI: `http://127.0.0.1:8000/oidccallback`
* Sign-out redirect URI: `http://127.0.0.1:8000/logout`
* Assignments: **Limit access to selected groups** - the three `moat-*` groups
* Save, and copy the **Client ID** and **Client secret**

### 4. The `default` authorization server
**Security > API > Authorization Servers > default**:

1. **Scopes > Add Scope**: name `groups`, display phrase `groups`, tick **Include in public metadata**. Moat asks
   for this scope (`oidc.scopes` in `moat/config/config.oidc.okta.local.yaml`).
2. **Claims > Add Claim**:

   | Field | Value |
   |---|---|
   | Name | `groups` |
   | Include in token type | **ID Token**, **Always** |
   | Value type | **Groups** |
   | Filter | **Matches regex** `moat-.*` |
   | Include in | **Any scope** |

3. **Access Policies**: a policy assigned to the Moat app (or **All clients**) with a rule that allows the
   **Authorization Code** grant. Add one if the tab is empty: **Add New Access Policy**, assign it to the app,
   then **Add Rule** with **Authorization Code** ticked and users and scopes left as **Any**.
4. **Token Preview**: your app, grant type **Authorization Code**, a test user, scopes
   `openid profile email groups`, **Preview Token**. The `id_token` must contain `"groups": ["moat-viewer"]` (or
   the user's group). If it does not, fix it here before starting Moat.

### 5. Run Moat
The issuer is the `default` server's, exactly as Okta shows it (no trailing slash):

```bash
OIDC_ISSUER=https://integrator-1234567.okta.com/oauth2/default \
OIDC_CLIENT_ID=0oa... \
OIDC_CLIENT_SECRET=... \
./scripts/run_local_okta.sh
```

Open http://127.0.0.1:8000 and repeat the Keycloak checks with your Okta users. A user in several `moat-*` groups
starts as a viewer (their lowest role) and can switch up with the role menu at the top of the page.

Moat reads the groups when a user signs in. After changing groups in Okta, log out of Moat and sign in again.

### Your own group names
To use existing Okta groups instead of `moat-*`, map them in `moat/config/config.oidc.okta.local.yaml` (names are
case-sensitive) and widen the claim's regex in step 4 to match them:

```yaml
oidc.viewer_role: Data Readers
oidc.privileged_role: Data Stewards
oidc.administrator_role: Moat Admins
```

### Troubleshooting
* **403 "has not been given access to Moat"**: the terminal running the script logs what Okta sent, e.g.
  `... has no Moat role in claims groups: {'groups': None}; token has claims [...]`.
    * `'groups': None` - no claim in the token. Check step 4 with **Token Preview**, and that `OIDC_ISSUER` ends in
      `/oauth2/default`: with the plain org URL, the claim added in step 4 is never used.
    * `'groups': [...]` without a Moat group - add the user to one (step 2), or map your group names (above).
* **"Policy evaluation failed"**, `access_denied` or `no_matching_policy` after signing in: no access policy covers
  the app (step 4.3).
* **`invalid_scope`**: the `groups` scope is missing from the `default` server (step 4.1).
* **Issuer mismatch** at start-up or sign-in: `OIDC_ISSUER` must equal the issuer in
  `https://<org>.okta.com/oauth2/default/.well-known/openid-configuration`.
* **Redirect URI errors**: the URIs in step 3 must use `127.0.0.1:8000` exactly.
* **"The email and secondary email domain must match"** when adding a user: see step 2.
