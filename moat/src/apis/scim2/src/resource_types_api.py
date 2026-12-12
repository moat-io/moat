from app_logger import Logger, get_logger
from flask import Blueprint, jsonify, make_response, request, Response
from .scim_api_config import api_config

logger: Logger = get_logger("scim2.resource_types_api")
bp = Blueprint(
    "scim2_resource_types",
    __name__,
    url_prefix=api_config.url_prefix + "ResourceTypes",
)
scim_url_prefix = f"{api_config.scim_source}/" if api_config.scim_source else ""


@bp.route("", methods=["GET"])
def get_resource_types():
    """
    Get the Resource Types.

    This endpoint returns information about the resource types supported by the SCIM service provider.
    """
    logger.info("Listing SCIM ResourceTypes")
    resource_types = {
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:ListResponse"],
        "totalResults": 2,
        "Resources": [
            {
                "schemas": ["urn:ietf:params:scim:schemas:core:2.0:ResourceType"],
                "id": "User",
                "name": "User",
                "endpoint": f"{scim_url_prefix}/Users",
                "description": "User Account",
                "schema": "urn:ietf:params:scim:schemas:core:2.0:User",
                "schemaExtensions": [
                    {
                        "schema": "urn:ietf:params:scim:schemas:extension:moatio:2.0:User",
                        "required": False,
                    },
                ],
                "meta": {
                    "location": f"{scim_url_prefix}/ResourceTypes/User",
                    "resourceType": "ResourceType",
                    "created": "2023-01-01T00:00:00Z",
                    "lastModified": "2023-01-01T00:00:00Z",
                    "version": 'W/"1"',
                },
            },
            {
                "schemas": ["urn:ietf:params:scim:schemas:core:2.0:ResourceType"],
                "id": "Group",
                "name": "Group",
                "endpoint": f"{scim_url_prefix}/Groups",
                "description": "Group",
                "schema": "urn:ietf:params:scim:schemas:core:2.0:Group",
                "schemaExtensions": [],
                "meta": {
                    "location": f"{scim_url_prefix}/ResourceTypes/Group",
                    "resourceType": "ResourceType",
                    "created": "2023-01-01T00:00:00Z",
                    "lastModified": "2023-01-01T00:00:00Z",
                    "version": 'W/"1"',
                },
            },
        ],
    }
    logger.debug("SCIM ResourceTypes response payload: %s", resource_types)

    response: Response = make_response(
        jsonify(resource_types),
    )
    response.headers["Content-Type"] = "application/scim+json"
    return response


@bp.route("/User", methods=["GET"])
def get_resource_type_user():
    """
    Get the User Resource Type.

    This endpoint returns information about the User resource type.
    """
    logger.info("Getting SCIM ResourceType id=User")
    resource_type = {
        "schemas": ["urn:ietf:params:scim:schemas:core:2.0:ResourceType"],
        "id": "User",
        "name": "User",
        "endpoint": f"{scim_url_prefix}/Users",
        "description": "User Account",
        "schema": "urn:ietf:params:scim:schemas:core:2.0:User",
        "schemaExtensions": [
            {
                "schema": "urn:ietf:params:scim:schemas:extension:moatio:2.0:User",
                "required": False,
            },
        ],
        "meta": {
            "location": f"{scim_url_prefix}/ResourceTypes/User",
            "resourceType": "ResourceType",
            "created": "2023-01-01T00:00:00Z",
            "lastModified": "2023-01-01T00:00:00Z",
            "version": 'W/"1"',
        },
    }
    logger.debug("SCIM ResourceType User response payload: %s", resource_type)

    response: Response = make_response(
        jsonify(resource_type),
    )
    response.headers["Content-Type"] = "application/scim+json"
    return response


@bp.route("/Group", methods=["GET"])
def get_resource_type_group():
    """
    Get the Group Resource Type.

    This endpoint returns information about the Group resource type.
    """
    logger.info("Getting SCIM ResourceType id=Group")
    resource_type = {
        "schemas": ["urn:ietf:params:scim:schemas:core:2.0:ResourceType"],
        "id": "Group",
        "name": "Group",
        "endpoint": f"{scim_url_prefix}/Groups",
        "description": "Group",
        "schema": "urn:ietf:params:scim:schemas:core:2.0:Group",
        "schemaExtensions": [],
        "meta": {
            "location": f"{scim_url_prefix}/ResourceTypes/Group",
            "resourceType": "ResourceType",
            "created": "2023-01-01T00:00:00Z",
            "lastModified": "2023-01-01T00:00:00Z",
            "version": 'W/"1"',
        },
    }
    logger.debug("SCIM ResourceType Group response payload: %s", resource_type)

    response: Response = make_response(
        jsonify(resource_type),
    )
    response.headers["Content-Type"] = "application/scim+json"
    return response
