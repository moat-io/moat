import json
import os
import re
from app_logger import Logger, get_logger
from flask import Blueprint, jsonify, make_response, Response
from .scim_api_config import api_config

logger: Logger = get_logger("scim2.schemas_api")
bp = Blueprint(
    "scim2_schemas",
    __name__,
    url_prefix=api_config.url_prefix + "Schemas",
)


def load_schemas() -> list[dict]:
    schema_file_pattern = re.compile(api_config.scim_schema_file_regex)
    schema_files = [
        filename
        for filename in sorted(os.listdir(api_config.scim_schema_path))
        if schema_file_pattern.fullmatch(filename)
        and os.path.isfile(os.path.join(api_config.scim_schema_path, filename))
    ]

    schemas = []
    for filename in schema_files:
        with open(os.path.join(api_config.scim_schema_path, filename)) as schema_file:
            schemas.append(json.load(schema_file))
    return schemas


@bp.route("", methods=["GET"])
def get_schemas():
    """
    Get the Schemas.

    This endpoint returns information about the schemas supported by the SCIM service provider.
    """
    schema_list: list[dict] = load_schemas()
    schemas = {
        "schemas": ["urn:ietf:params:scim:api:messages:2.0:ListResponse"],
        "totalResults": len(schema_list),
        "Resources": schema_list,
    }

    response: Response = make_response(
        jsonify(schemas),
    )
    response.headers["Content-Type"] = "application/scim+json"
    return response


@bp.route("/<path:schema_id>", methods=["GET"])
def get_schema(schema_id):
    """
    Get the schema with the given ID.
    """
    schema = next(
        (schema for schema in load_schemas() if schema.get("id") == schema_id),
        None,
    )
    if schema is None:
        response: Response = make_response(
            jsonify(
                {
                    "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                    "detail": f"Schema with ID {schema_id} not found",
                    "status": 404,
                }
            ),
            404,
        )
    else:
        response = make_response(jsonify(schema))
    response.headers["Content-Type"] = "application/scim+json"
    return response
