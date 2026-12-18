#!/usr/bin/env python3
"""Exercise SCIM User operations against a running Moat SCIM service."""

import argparse
import logging
import os
import sys
import uuid
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv

USER_SCHEMA = "urn:ietf:params:scim:schemas:core:2.0:User"
MOATIO_USER_SCHEMA = "urn:ietf:params:scim:schemas:extension:moatio:2.0:User"
LIST_RESPONSE_SCHEMA = "urn:ietf:params:scim:api:messages:2.0:ListResponse"
ERROR_SCHEMA = "urn:ietf:params:scim:api:messages:2.0:Error"
SCIM_MEDIA_TYPE = "application/scim+json"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("scim2_test")


def assert_scim_content_type(response: requests.Response) -> None:
    content_type = response.headers.get("Content-Type", "").split(";", 1)[0].strip()
    assert (
        content_type.lower() == SCIM_MEDIA_TYPE
    ), f"Expected {SCIM_MEDIA_TYPE}, got {content_type or '<missing>'}"
    logger.info("Validated response Content-Type: %s", content_type)


def assert_resource(actual: dict[str, Any], expected: dict[str, Any]) -> None:
    """Check all submitted/expected attributes while allowing SCIM metadata fields."""
    for key, value in expected.items():
        assert actual.get(key) == value, (
            f"Resource field {key!r} differed: "
            f"expected {value!r}, got {actual.get(key)!r}"
        )
    logger.info("Validated resource fields: %s", ", ".join(expected))


def assert_error(response: requests.Response, status: int) -> None:
    assert (
        response.status_code == status
    ), f"Expected HTTP {status}, got {response.status_code}: {response.text}"
    assert_scim_content_type(response)
    error = response.json()
    assert error.get("schemas") == [ERROR_SCHEMA], error
    assert str(error.get("status")) == str(status), error
    logger.info("Validated SCIM error response for HTTP %s", status)


def print_test_separator() -> None:
    print(file=sys.stderr)


def main() -> int:
    logger.info("Loading SCIM test settings")
    load_dotenv(Path(__file__).resolve().parent.parent / ".env", override=False)

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--base-url",
        default=os.getenv("SCIM_BASE_URL", "http://localhost:8000/api/scim/v2"),
        help="SCIM service base URL (default: SCIM_BASE_URL or localhost)",
    )
    parser.add_argument(
        "--token",
        default=os.getenv("SCIM_ACCESS_TOKEN"),
        help="OAuth2 bearer token (default: SCIM_ACCESS_TOKEN)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=15,
        help="HTTP timeout in seconds (default: 15)",
    )
    args = parser.parse_args()

    users_url = f"{args.base_url.rstrip('/')}/Users"
    logger.info("SCIM Users endpoint: %s", users_url)
    logger.info("HTTP timeout: %s seconds", args.timeout)
    headers = {
        "Accept": SCIM_MEDIA_TYPE,
        "Content-Type": SCIM_MEDIA_TYPE,
    }
    if args.token:
        headers["Authorization"] = f"Bearer {args.token}"

    logger.info("Authorization header configured: %s", "Authorization" in headers)
    run_id = uuid.uuid4().hex
    external_id = f"scim2-test-{run_id}"
    client_supplied_id = f"client-id-{run_id}"
    expected_user: dict[str, Any] = {
        "schemas": [USER_SCHEMA, MOATIO_USER_SCHEMA],
        "externalId": external_id,
        "userName": f"scim2-test-{run_id}",
        "name": {"givenName": "SCIM", "familyName": "Test"},
        "email": f"scim2-test-{run_id}@example.invalid",
        "active": True,
        MOATIO_USER_SCHEMA: {
            "attributes": [{"Key": "TestRun", "Values": [run_id]}],
            "trinoUsername": f"scim2-test-{run_id}",
            "entraObjectId": run_id,
            "redshiftUsername": f"scim2-test-{run_id}",
        },
    }
    created_ids: set[str] = set()
    logger.info("Starting test run %s", run_id)

    with requests.Session() as client:
        try:
            # SCIM assigns the resource id; externalId remains source-owned data.
            print_test_separator()
            logger.info("Step 1/10: POST a new User (externalId=%s)", external_id)
            response = client.post(
                users_url,
                headers=headers,
                json=expected_user,
                timeout=args.timeout,
            )
            logger.info("POST User returned HTTP %s", response.status_code)
            assert response.status_code == 201, (
                f"Expected HTTP 201 from User creation, got {response.status_code}: "
                f"{response.text}"
            )
            assert_scim_content_type(response)
            created_user = response.json()
            user_id = created_user.get("id")
            assert isinstance(user_id, str) and user_id, created_user
            created_ids.add(user_id)
            logger.info("Server-assigned User id: %s", user_id)
            assert_resource(created_user, expected_user | {"id": user_id})

            # The source identifier must not be accepted a second time.
            print_test_separator()
            logger.info("Step 2/10: POST another User with duplicate externalId")
            duplicate_user = expected_user | {
                "userName": f"scim2-duplicate-{run_id}",
                "email": f"scim2-duplicate-{run_id}@example.invalid",
            }
            response = client.post(
                users_url,
                headers=headers,
                json=duplicate_user,
                timeout=args.timeout,
            )
            logger.info(
                "Duplicate externalId POST returned HTTP %s", response.status_code
            )
            if response.status_code == 201:
                duplicate_created = response.json().get("id")
                if isinstance(duplicate_created, str) and duplicate_created:
                    created_ids.add(duplicate_created)
            assert_error(response, 409)

            print_test_separator()
            logger.info("Step 3/10: POST another User with duplicate userName")
            duplicate_username_user = expected_user | {
                "externalId": f"{external_id}-username-conflict",
                "email": f"scim2-duplicate-username-{run_id}@example.invalid",
            }
            response = client.post(
                users_url,
                headers=headers,
                json=duplicate_username_user,
                timeout=args.timeout,
            )
            logger.info(
                "Duplicate userName POST returned HTTP %s", response.status_code
            )
            if response.status_code == 201:
                duplicate_created = response.json().get("id")
                if isinstance(duplicate_created, str) and duplicate_created:
                    created_ids.add(duplicate_created)
            assert_error(response, 409)

            # PUT replaces the existing representation; its path owns the id.
            print_test_separator()
            logger.info("Step 4/10: PUT update for existing User id=%s", user_id)
            updated_user = expected_user | {
                "name": {"givenName": "Updated", "familyName": "SCIM"},
                "active": False,
                MOATIO_USER_SCHEMA: expected_user[MOATIO_USER_SCHEMA]
                | {"attributes": [{"Key": "TestRun", "Values": [run_id, "updated"]}]},
            }
            response = client.put(
                f"{users_url}/{user_id}",
                headers=headers,
                json=updated_user | {"id": client_supplied_id},
                timeout=args.timeout,
            )
            logger.info("PUT update returned HTTP %s", response.status_code)
            assert response.status_code == 200, (
                f"Expected HTTP 200 from User update, got {response.status_code}: "
                f"{response.text}"
            )
            assert_scim_content_type(response)
            assert_resource(
                response.json(),
                updated_user | {"id": user_id},
            )
            logger.info("Existing User update payload validated")

            # PUT to an unknown id must not create a User.
            print_test_separator()
            logger.info("Step 5/10: PUT to a random, non-existent User id")
            requested_id = str(uuid.uuid4())
            put_missing_user = expected_user | {
                "externalId": f"{external_id}-missing-put",
                "userName": f"scim2-missing-put-{run_id}",
                "email": f"scim2-missing-put-{run_id}@example.invalid",
            }
            logger.info("PUT path id=%s", requested_id)
            response = client.put(
                f"{users_url}/{requested_id}",
                headers=headers,
                json=put_missing_user,
                timeout=args.timeout,
            )
            logger.info("PUT to missing User id returned HTTP %s", response.status_code)
            if response.status_code == 201:
                unexpectedly_created_id = response.json().get("id")
                if isinstance(unexpectedly_created_id, str) and unexpectedly_created_id:
                    created_ids.add(unexpectedly_created_id)
            assert_error(response, 404)
            missing_put_get = client.get(
                f"{users_url}/{requested_id}",
                headers=headers,
                timeout=args.timeout,
            )
            logger.info(
                "GET after PUT to missing User id returned HTTP %s",
                missing_put_get.status_code,
            )
            assert_error(missing_put_get, 404)

            # A SCIM ListResponse reports its schema, pagination, count, and resources.
            print_test_separator()
            logger.info("Step 6/10: GET Users list (startIndex=1, count=10000)")
            response = client.get(
                users_url,
                headers=headers,
                params={"startIndex": 1, "count": 10000},
                timeout=args.timeout,
            )
            logger.info("GET Users list returned HTTP %s", response.status_code)
            assert response.status_code == 200, (
                f"Expected HTTP 200 from User list, got {response.status_code}: "
                f"{response.text}"
            )
            assert_scim_content_type(response)
            listing = response.json()
            assert LIST_RESPONSE_SCHEMA in listing.get("schemas", []), listing
            assert listing.get("startIndex") == 1, listing
            assert (
                listing.get("itemsPerPage") == 10000
            ), "ListResponse itemsPerPage should equal the number 10000"
            assert listing.get("totalResults", 0) >= 1, listing
            resources_by_id = {
                resource.get("id"): resource
                for resource in listing.get("Resources", [])
            }
            assert_resource(resources_by_id[user_id], updated_user | {"id": user_id})
            assert all(
                resource.get("externalId") != put_missing_user["externalId"]
                and resource.get("userName") != put_missing_user["userName"]
                for resource in listing.get("Resources", [])
            ), "PUT to a missing id must not create a User"
            logger.info(
                "ListResponse validated: totalResults=%s, itemsPerPage=%s, "
                "returned Resources=%s",
                listing.get("totalResults"),
                listing.get("itemsPerPage"),
                len(listing.get("Resources", [])),
            )

            # Each supported SCIM equality filter should return the matching User.
            print_test_separator()
            logger.info("Step 7/10: GET Users with each supported eq filter")
            for attribute, value in (
                ("externalId", external_id),
                ("userName", updated_user["userName"]),
                ("email", updated_user["email"]),
                ("active", "false"),
            ):
                print_test_separator()
                filter_value = value if attribute == "active" else f'"{value}"'
                filter_expression = f"{attribute} eq {filter_value}"
                response = client.get(
                    users_url,
                    headers=headers,
                    params={"filter": filter_expression},
                    timeout=args.timeout,
                )
                logger.info(
                    "GET Users with filter %s returned HTTP %s",
                    filter_expression,
                    response.status_code,
                )
                assert response.status_code == 200, (
                    f"Expected HTTP 200 for filter {filter_expression}, "
                    f"got {response.status_code}: {response.text}"
                )
                assert_scim_content_type(response)
                filtered_listing = response.json()
                assert LIST_RESPONSE_SCHEMA in filtered_listing.get(
                    "schemas", []
                ), filtered_listing
                assert filtered_listing.get("totalResults") == 1, filtered_listing
                assert filtered_listing.get("Resources") == [
                    updated_user | {"id": user_id}
                ], filtered_listing

            # GET returns each created resource as a SCIM User representation.
            print_test_separator()
            logger.info("Step 8/10: GET each created User")
            for resource_id, expected in ((user_id, updated_user | {"id": user_id}),):
                response = client.get(
                    f"{users_url}/{resource_id}",
                    headers=headers,
                    timeout=args.timeout,
                )
                logger.info(
                    "GET User id=%s returned HTTP %s",
                    resource_id,
                    response.status_code,
                )
                assert response.status_code == 200, (
                    f"Expected HTTP 200 from User GET, got {response.status_code}: "
                    f"{response.text}"
                )
                assert_scim_content_type(response)
                assert_resource(response.json(), expected)

            print_test_separator()
            logger.info("Step 9/10: verify 404 responses for an unknown User id")
            missing_id = f"missing-{uuid.uuid4().hex}"
            missing_get = client.get(
                f"{users_url}/{missing_id}",
                headers=headers,
                timeout=args.timeout,
            )
            logger.info("GET unknown User id returned HTTP %s", missing_get.status_code)
            assert_error(missing_get, 404)
            missing_delete = client.delete(
                f"{users_url}/{missing_id}",
                headers=headers,
                timeout=args.timeout,
            )
            logger.info(
                "DELETE unknown User id returned HTTP %s", missing_delete.status_code
            )
            assert_error(missing_delete, 404)

            print_test_separator()
            logger.info("Step 10/10: DELETE created Users")
            for resource_id in (user_id,):
                logger.info("Deleting User id=%s", resource_id)
                response = client.delete(
                    f"{users_url}/{resource_id}",
                    headers=headers,
                    timeout=args.timeout,
                )
                logger.info(
                    "DELETE User id=%s returned HTTP %s",
                    resource_id,
                    response.status_code,
                )
                assert response.status_code == 204, (
                    f"Expected HTTP 204 from User deletion, got "
                    f"{response.status_code}: {response.text}"
                )
                assert (
                    not response.content
                ), "SCIM DELETE success must not return a response body"
                created_ids.discard(resource_id)
                logger.info("User deleted; response body is empty")

                logger.info(
                    "Verifying GET returns 404 for deleted User id=%s", resource_id
                )
                deleted_get = client.get(
                    f"{users_url}/{resource_id}",
                    headers=headers,
                    timeout=args.timeout,
                )
                logger.info(
                    "GET deleted User id=%s returned HTTP %s",
                    resource_id,
                    deleted_get.status_code,
                )
                assert_error(deleted_get, 404)

            logger.info(
                "SCIM User create, conflict, update, PUT-create, list, GET, "
                "DELETE, and GET-after-delete checks passed."
            )
            return 0
        finally:
            # Keep failed checks from leaving test users in the service.
            if created_ids:
                logger.warning(
                    "Cleaning up %s User(s) after an incomplete run", len(created_ids)
                )
            for resource_id in created_ids:
                try:
                    logger.info("Cleanup DELETE User id=%s", resource_id)
                    cleanup = client.delete(
                        f"{users_url}/{resource_id}",
                        headers=headers,
                        timeout=args.timeout,
                    )
                    if cleanup.status_code not in (204, 404):
                        print(
                            f"Warning: cleanup of test user {resource_id} returned "
                            f"HTTP {cleanup.status_code}: {cleanup.text}",
                            file=sys.stderr,
                        )
                    else:
                        logger.info(
                            "Cleanup User id=%s returned HTTP %s",
                            resource_id,
                            cleanup.status_code,
                        )
                except requests.RequestException as error:
                    print(
                        f"Warning: cleanup of test user {resource_id} failed: {error}",
                        file=sys.stderr,
                    )


if __name__ == "__main__":
    raise SystemExit(main())
