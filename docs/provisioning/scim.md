# SCIM2.0
Moat provides a `SCIM2.0` compliant interface to make it easy for identity providers and other supported client types.

## Configuration
### Client Configuration
When connecting a client to moat's SCIM2.0 server, minimal configuration is required as a `/ServiceProviderConfig` 
endpoint has been provided, which allows auto-configuration of clients. 

The SCIM2.0 service is available at `/api/scim/v2/` by default.

To serve SCIM endpoints under a source-specific path, set `api.scim.scim_source`. For example:

```yaml
api.scim.scim_source: identity-provider
```

With this setting, SCIM endpoints are available under `/api/scim/v2/identity-provider/` (for example,
`/api/scim/v2/identity-provider/Users`). If omitted or set to `null`, the source segment is not included.

### Authentication
See [auth](../security/auth.md) for details of API authentication 

## Schemas
Moat provides three SCIM schemas: the core User and Group schemas, and a Moatio User extension.

The schema files are located in `moat/src/apis/scim2/schema`:

* `scim_user_schema.json`
* `scim_group_schema.json`
* `scim_moatio_user_schema.json`

Schema definitions are provided as individual JSON files on the Moat filesystem. To add or replace definitions, mount the
files in the configured schema directory and ensure their filenames match the configured regex:

```yaml
api.scim.scim_schema_path: /opt/moat/scim
api.scim.scim_schema_file_regex: scim_.*_schema\.json
```

By default, the directory is the bundled `moat/src/apis/scim2/schema` directory (resolved relative to the SCIM API
package) and the regex is `scim_.*_schema\.json`. Every matching JSON file is loaded and exposed by the `/Schemas`
collection endpoint. Each file should contain a SCIM Schema resource, including an `id` and its schema attributes. For
example:

```json
{
  "id": "urn:example:params:scim:schemas:custom:Employee",
  "name": "Employee",
  "description": "Custom employee attributes",
  "attributes": [
    {
      "name": "department",
      "type": "string",
      "multiValued": false,
      "description": "Employee department",
      "required": false,
      "mutability": "readWrite",
      "returned": "default",
      "uniqueness": "none"
    }
  ]
}
```

Custom schema definitions can be presented in exactly the same way: put each definition in a matching JSON file in the
configured directory. Clients can list all discovered schemas at `/Schemas` or retrieve an individual definition at
`/Schemas/<schema-id>` (URL-encode the schema ID as required by the client). Publishing a schema describes its
attributes to SCIM clients; payload extraction is configured separately as described below.

### urn:ietf:params:scim:schemas:core:2.0:User

| Field                  | Type    | Purpose                                               |
|------------------------|---------|-------------------------------------------------------|
| `id`                   | string  | User ID assigned by Moat                              |
| `externalId`           | string  | Source system's identifier, returned without changes  |
| `userName`             | string  | User's username                                       |
| `name.givenName`       | string  | User's first name                                     |
| `name.familyName`      | string  | User's last name                                      |
| `email`                | string  | User's single email address                           |
| `active`               | boolean | Whether the user is active                            |

### User IDs and source identifiers

Moat assigns each User's SCIM `id` as a UUID when the User is created. The `id` is
Moat-owned: clients should not send it on POST or expect a supplied value to be
preserved. Use `externalId` for the identity-provider's own identifier. Moat stores
and returns `externalId` unchanged, and rejects duplicate `externalId` values with
HTTP `409 Conflict`. Duplicate `userName` values are also rejected with HTTP `409`.

PUT updates an existing User identified by the `id` in the URL. The URL's `id` takes
precedence over any `id` in the request body. PUT to an unknown User ID returns
HTTP `404 Not Found`; it does not create a User.

### User list query parameters

`GET /Users` supports these query parameters:

| Parameter   | Description |
|-------------|-------------|
| `startIndex` | 1-based index of the first result to return (default `1`) |
| `count` | Maximum number of results to return (default `10000`) |
| `filter` | One equality filter using `eq` on `externalId`, `userName`, `email`, or `active` |

String values must be double-quoted; `active` uses the unquoted boolean values
`true` or `false`. String matching is case-insensitive. Other attributes and
operators are not supported. An unsupported or malformed filter returns HTTP `400`.
`totalResults` reports the number of users matching the filter before pagination.

For example, to find a user by the source-owned identifier and return the first 10
matches:

```shell
curl --get 'https://moat.example/api/scim/v2/Users' \
  --data-urlencode 'filter=externalId eq "directory-user-123"' \
  --data-urlencode 'startIndex=1' \
  --data-urlencode 'count=10'
```

Equivalent filters include `userName eq "alice"`, `email eq "alice@example.com"`,
and `active eq true`.

### urn:ietf:params:scim:schemas:extension:moatio:2.0:User

The Moatio User extension provides Moat-specific identity fields and a collection of user attributes:

| Field                  | Type                    | Purpose                               |
|------------------------|-------------------------|---------------------------------------|
| `attributes`           | array of complex values | Additional attributes for Moat        |
| `attributes[].Key`     | string                  | Attribute name                        |
| `attributes[].Values`  | array of strings        | Attribute values                      |
| `trinoUsername`        | string                  | Username for the user's Trino account |
| `entraObjectId`        | string                  | Microsoft Entra object ID             |
| `redshiftUsername`     | string                  | Username for the user's Redshift account |



### urn:ietf:params:scim:schemas:core:2.0:Group

| Field             | Type   | Purpose                                               |
|-------------------|--------|-------------------------------------------------------|
| `id`              | string | Group ID assigned by Moat                             |
| `externalId`      | string | Source system's identifier, returned without changes  |
| `displayName`     | string | The group name from the source                        |
| `members`         | array  |                                                       |
| `members.value`   | string | Member username (Should match `User.userName`)        |
| `members.type`    | string | Member type `User` or `Group`                         |
| `members.$ref`    | string | The URI of this group                                 |
| `members.display` | string | Human readable name or description                    |


### Schema Customisation
The schemas are configurable to suit your specific use case. To use a custom schema, follow these steps:

#### 1. Define and mount custom schema file
Edit your schema file and store/mount it in the local filesystem, e.g `/opt/moat/scim/`

The schema file must be `JSON` format and be generally compliant with the SCIM2.0 protocol. Many examples are available

#### 2. Define `jsonpaths` to extract the required information
Moat's SCIM interface uses `jsonpath` to extract the required values from the SCIM payload which are needed for ingestion
into the database. See the `ScimConfig` class or [configuration](../config/properties.md) for details.

```
// schema (core user)
{
    "id": "urn:ietf:params:scim:schemas:core:2.0:User",
    "name": "User",
    "description": "User Account",
    "attributes": [
        {
            "name": "userName",
            ...
        },
        {
            "name": "email",
            ...
        },
    ]
}

// payload
{
    "schemas": [
        "urn:ietf:params:scim:schemas:core:2.0:User",
        "urn:ietf:params:scim:schemas:extension:moatio:2.0:User"
    ],
    "externalId": "alice.cooper@source",
    "userName": "alice.cooper",
    "email": "alice.cooper@moat.io",
    "urn:ietf:params:scim:schemas:extension:moatio:2.0:User": {
        "attributes": [
            {"Key": "Employee", "Values": ["True"]},
            {"Key": "Redact", "Values": ["PII"]},
            {"Key": "Domain", "Values": ["Sales, Customer, HR"]}
        ],
        "trinoUsername": "alice.cooper",
        "entraObjectId": "1234567890",
        "redshiftUsername": "alice.cooper"
    }
}

// config
scim.principal_fq_name_jsonpath: "$.userName"
scim.principal_email_jsonpath: "$.email"
scim.principal_attributes_jsonpath: "$.'urn:ietf:params:scim:schemas:extension:moatio:2.0:User'.attributes"
```

#### 3. Run the SCIM test tool to check for compliance
Check [developer setup](../developer_setup.md) for details of the `scim2-cli` tool which can be used to test schemas

### Attribute extraction
As Moat is designed for both ABAC and RBAC usage, the SCIM interface supports attributes to be extracted from any part of the payload.

In this example, the Moatio extension's `attributes` list is extracted using the `jsonpath` expression.
Each item's `Key` and `Values` become a key-value attribute on the user.

Multi-value attributes are stored as comma-seperated text, but split into individual values by the bundler.

```
// payload
{
    "schemas": [
        "urn:ietf:params:scim:schemas:core:2.0:User",
        "urn:ietf:params:scim:schemas:extension:moatio:2.0:User"
    ],
    "externalId": "alice.cooper@source",
    "userName": "alice.cooper",
    "email": "alice.cooper@moat.io",
    "urn:ietf:params:scim:schemas:extension:moatio:2.0:User": {
        "attributes": [
            {"Key": "Employee", "Values": ["True"]},
            {"Key": "Redact", "Values": ["PII"]},
            {"Key": "Domain", "Values": ["Sales", "Customer", "HR"]}
        ],
        "trinoUsername": "alice.cooper",
        "entraObjectId": "1234567890",
        "redshiftUsername": "alice.cooper"
    }
}

// config
scim.principal_attributes_jsonpath = "$.'urn:ietf:params:scim:schemas:extension:moatio:2.0:User'.attributes"
```

**Extracted Attributes**

| Key          | Value             |
|--------------|-------------------|
| Employee     | True              |
| Redact       | PII               |
| Domain       | Sales,Customer,HR |



## Use by non-scim clients
A client does not need to implement the full SCIM protocol in order to interact with the SCIM APIs. Fully-compliant 
SCIM clients will use the metadata APIs (`/ResourceTypes`) etc, however simpler clients may prefer to directly use the
`/User` and `/Group` endpoints. Each of these endpoints provides a standard CRUD interface via REST.
