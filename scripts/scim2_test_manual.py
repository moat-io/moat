import sys, os, uuid
import requests
import logging
from dotenv import load_dotenv
from pathlib import Path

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


base_url = "http://localhost:8000/api/scim/v2"
users_url = f"{base_url.rstrip('/')}/Users"


def print_test_separator() -> None:
    print(file=sys.stderr)


def wait_for_key_to_continue(next_step: str) -> None:
    print_test_separator()
    input(f"Press Enter to continue to {next_step}...")


def main() -> int:
    logger.info("Loading SCIM test settings")
    load_dotenv(Path(__file__).resolve().parent.parent / ".env", override=False)

    headers = {
        "Accept": SCIM_MEDIA_TYPE,
        "Content-Type": SCIM_MEDIA_TYPE,
        "Authorization": f"Bearer {os.getenv("SCIM_ACCESS_TOKEN")}",
    }

    run_id = uuid.uuid4().hex
    external_id = f"scim2-test-{run_id}"
    client_supplied_id = f"client-id-{run_id}"

    expected_user: dict = {
        "schemas": [USER_SCHEMA, MOATIO_USER_SCHEMA],
        "externalId": external_id,
        "userName": f"scim2-test-{run_id}",
        "name": {"givenName": "SCIM", "familyName": "Test"},
        "email": f"scim2-test-{run_id}@example.invalid",
        "active": True,
        MOATIO_USER_SCHEMA: {
            "attributes": [{"Key": "TestAttr1", "Values": [run_id]}],
            "trinoUsername": f"scim2-test-{run_id}",
            "entraObjectId": None,
            "redshiftUsername": f"scim2-test-{run_id}",
        },
    }

    # create the user
    print_test_separator()
    logger.info("Step 1/10: POST a User")
    response = requests.post(users_url, headers=headers, json=expected_user)
    logger.info("POST User returned HTTP %s", response.status_code)

    user_id = response.json().get("id")
    logger.info("Server-assigned User id: %s", user_id)
    assert response.json() == expected_user | {"id": user_id}
    wait_for_key_to_continue("Step 2/10: add new attributes")

    # add new attributes
    print_test_separator()
    logger.info("Step 2/10: PUT the User with new attributes")
    expected_user[MOATIO_USER_SCHEMA]["attributes"].append(
        {"Key": "TestAttr2", "Values": ["Hello", "World"]}
    )
    response = requests.put(
        f"{users_url}/{user_id}", headers=headers, json=expected_user
    )
    logger.info("PUT User returned HTTP %s", response.status_code)
    assert response.status_code == 200
    wait_for_key_to_continue("Step 3/10: update an attribute")

    # update an attribute
    print_test_separator()
    logger.info("Step 3/10: PUT the User with updated attribute")
    expected_user[MOATIO_USER_SCHEMA]["attributes"][0]["Values"] = ["Updated"]
    response = requests.put(
        f"{users_url}/{user_id}", headers=headers, json=expected_user
    )
    logger.info("PUT User returned HTTP %s", response.status_code)
    assert response.status_code == 200
    wait_for_key_to_continue("Step 4/10: double update an attribute")

    # double update an attribute
    print_test_separator()
    logger.info("Step 4/10: PUT the User with double updated attribute")
    expected_user[MOATIO_USER_SCHEMA]["attributes"][0]["Values"] = ["New", "Again"]
    response = requests.put(
        f"{users_url}/{user_id}", headers=headers, json=expected_user
    )
    logger.info("PUT User returned HTTP %s", response.status_code)
    assert response.status_code == 200
    wait_for_key_to_continue("Step 5/10: delete one entire attribute")

    # delete one entire attribute
    print_test_separator()
    logger.info("Step 5/10: DELETE the User attribute")
    del expected_user[MOATIO_USER_SCHEMA]["attributes"][0]
    response = requests.put(
        f"{users_url}/{user_id}", headers=headers, json=expected_user
    )
    logger.info("PUT User returned HTTP %s", response.status_code)
    assert response.status_code == 200
    wait_for_key_to_continue("Step 6/10: delete one value from an attribute")

    # delete one value from an attribute
    print_test_separator()
    logger.info("Step 6/10: DELETE one value from the User attribute")
    expected_user[MOATIO_USER_SCHEMA]["attributes"][0]["Values"].pop()
    response = requests.put(
        f"{users_url}/{user_id}", headers=headers, json=expected_user
    )
    logger.info("PUT User returned HTTP %s", response.status_code)
    assert response.status_code == 200
    wait_for_key_to_continue("Step 7/10: change the User email")

    # change the users email
    print_test_separator()
    logger.info("Step 7/10: CHANGE the User email")
    expected_user["email"] = "updated@example.com"
    response = requests.put(
        f"{users_url}/{user_id}", headers=headers, json=expected_user
    )
    logger.info("PUT User returned HTTP %s", response.status_code)
    assert response.status_code == 200
    wait_for_key_to_continue("Step 8/10: change the User status")

    # change the users status
    print_test_separator()
    logger.info("Step 8/10: CHANGE the User status")
    expected_user["active"] = False
    response = requests.put(
        f"{users_url}/{user_id}", headers=headers, json=expected_user
    )
    logger.info("PUT User returned HTTP %s", response.status_code)
    assert response.status_code == 200
    wait_for_key_to_continue("Step 9/10: change the User identity fields")

    # change the users username, first name, and last name and external id
    print_test_separator()
    logger.info(
        "Step 9/10: CHANGE the User name, and external id"
    )
    expected_user["name"]["givenName"] = "Updated"
    expected_user["name"]["familyName"] = "SCIM"
    expected_user["externalId"] = f"scim2-updated-{run_id}"
    response = requests.put(
        f"{users_url}/{user_id}", headers=headers, json=expected_user
    )
    logger.info("PUT User returned HTTP %s", response.status_code)
    assert response.status_code == 200
    wait_for_key_to_continue("Step 10/10: delete the user")

    # delete the user
    print_test_separator()
    logger.info("Step 10/10: DELETE the User")
    response = requests.delete(f"{users_url}/{user_id}", headers=headers)
    logger.info("DELETE User returned HTTP %s", response.status_code)
    assert response.status_code == 204


if __name__ == "__main__":
    raise SystemExit(main())
