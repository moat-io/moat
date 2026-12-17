from app_logger import Logger, get_logger
from flask import Blueprint, jsonify, make_response, request, Response, g
import uuid
from apis.common import authenticate
from models import PrincipalGroupDbo
from services.scim2 import ScimGroupConflictError, ScimGroupsService
from .scim_api_config import api_config

logger: Logger = get_logger("scim2.groups_api")
bp = Blueprint("scim2_groups", __name__, url_prefix=api_config.url_prefix + "Groups")


def create_id() -> str:
    return str(uuid.uuid4())


@bp.route("", methods=["GET"])
@authenticate(api_config=api_config, scope=api_config.oauth2_read_scope)
def get_groups():
    # TODO validate these
    start_index: int = int(request.args.get("startIndex", 1))
    count: int = int(request.args.get("count", 10000))
    logger.info("Listing SCIM Groups: startIndex=%s count=%s", start_index, count)

    with g.database.Session.begin() as session:
        group_count, principal_groups = ScimGroupsService.get_groups(
            session=session,
            offset=start_index - 1,
            count=count,
        )

        groups = {
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:ListResponse"],
            "totalResults": group_count,
            "startIndex": start_index,
            "itemsPerPage": count,
            "Resources": [
                ScimGroupsService.to_scim_payload(pg) for pg in principal_groups
            ],
        }
        logger.debug("SCIM Group list response payload: %s", groups)
        logger.info("Listed %s SCIM Groups", group_count)
        g.event_logger.log_event(
            asset="scim.group",
            action="read",
            context={
                "operation": "list",
                "start_index": start_index,
                "count": count,
                "total_results": group_count,
                "status": 200,
            },
        )

        response: Response = make_response(
            jsonify(groups),
        )
    response.headers["Content-Type"] = "application/scim+json"
    return response


@bp.route("/<group_id>", methods=["GET"])
@authenticate(api_config=api_config, scope=api_config.oauth2_read_scope)
def get_group(group_id):
    logger.info("Getting SCIM Group id=%s", group_id)
    with g.database.Session.begin() as session:
        principal_group: PrincipalGroupDbo = ScimGroupsService.get_group_by_id(
            session=session, source_uid=group_id
        )
        if not principal_group:
            logger.info("SCIM Group not found id=%s", group_id)
            error_payload = {
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                "detail": f"Group with ID {group_id} not found",
                "status": 404,
            }
            logger.debug("SCIM Group GET response payload: %s", error_payload)
            g.event_logger.log_event(
                asset="scim.group",
                action="read",
                context={"id": group_id, "status": 404},
            )
            response: Response = make_response(
                jsonify(error_payload),
            )
            response.status_code = 404
        else:
            payload = ScimGroupsService.to_scim_payload(principal_group)
            logger.debug("SCIM Group GET response payload: %s", payload)
            logger.info("Retrieved SCIM Group id=%s", group_id)
            g.event_logger.log_event(
                asset="scim.group",
                action="read",
                context={"id": group_id, "status": 200},
            )
            response: Response = make_response(
                jsonify(payload),
            )
    response.headers["Content-Type"] = "application/scim+json"
    return response


@bp.route("", methods=["POST"])
@authenticate(api_config=api_config, scope=api_config.oauth2_write_scope)
def create_group():
    scim_payload = request.json
    logger.info(
        "Creating SCIM Group displayName=%s",
        scim_payload.get("displayName") if scim_payload else None,
    )
    logger.debug("SCIM Group POST request payload: %s", scim_payload)
    source_uid = create_id()
    scim_payload = scim_payload | {"id": source_uid}

    with g.database.Session.begin() as session:
        if ScimGroupsService.group_exists(session=session, source_uid=source_uid):
            logger.warning("SCIM Group ID collision for generated id=%s", source_uid)
            error_payload = {
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                "detail": f"Group with ID {source_uid} already exists",
                "status": 409,
            }
            logger.debug("SCIM Group POST response payload: %s", error_payload)
            g.event_logger.log_event(
                asset="scim.group",
                action="create",
                log="conflict",
                context={"id": source_uid, "status": 409},
            )
            response: Response = make_response(
                jsonify(error_payload),
            )
            response.status_code = 409

        else:
            try:
                ScimGroupsService.create_group(
                    session=session,
                    scim_payload=scim_payload,
                )
            except ScimGroupConflictError as error:
                error_payload = {
                    "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                    "detail": str(error),
                    "status": 409,
                }
                response = make_response(jsonify(error_payload), 409)
                g.event_logger.log_event(
                    asset="scim.group",
                    action="create",
                    log="conflict",
                    context={"id": source_uid, "status": 409},
                )
            else:
                session.commit()
                logger.info("Created SCIM Group id=%s", source_uid)
                logger.debug("SCIM Group POST response payload: %s", scim_payload)
                g.event_logger.log_event(
                    asset="scim.group",
                    action="create",
                    context={"id": source_uid, "status": 201},
                )
                response: Response = make_response(jsonify(scim_payload), 201)
    response.headers["Content-Type"] = "application/scim+json"
    return response


@bp.route("/<group_id>", methods=["PUT"])
@authenticate(api_config=api_config, scope=api_config.oauth2_write_scope)
def update_group(group_id):
    """
    Update a Group.

    This endpoint updates an existing Group.
    """
    scim_payload = request.json
    logger.info("Upserting SCIM Group at id=%s", group_id)
    logger.debug("SCIM Group PUT request payload: %s", scim_payload)

    with g.database.Session.begin() as session:
        principal_group: PrincipalGroupDbo = ScimGroupsService.get_group_by_id(
            session=session, source_uid=group_id
        )
        if not principal_group:
            logger.info("Cannot update missing SCIM Group id=%s", group_id)
            error_payload = {
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                "detail": f"Group with ID {group_id} not found",
                "status": 404,
            }
            g.event_logger.log_event(
                asset="scim.group",
                action="update",
                context={"id": group_id, "status": 404},
            )
            response = make_response(jsonify(error_payload), 404)
        else:
            source_uid = principal_group.source_uid
            scim_payload = scim_payload | {"id": source_uid}
            try:
                ScimGroupsService.update_group(
                    session=session,
                    scim_payload=scim_payload,
                    principal_group=principal_group,
                )
            except ScimGroupConflictError as error:
                response = make_response(jsonify({
                    "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                    "detail": str(error),
                    "status": 409,
                }), 409)
            else:
                response: Response = make_response(
                    jsonify(ScimGroupsService.to_scim_payload(principal_group)),
                )
                session.commit()
                logger.debug("SCIM Group PUT response payload: %s", response.get_json())
                logger.info("Updated SCIM Group id=%s", source_uid)
                g.event_logger.log_event(
                    asset="scim.group",
                    action="update",
                    context={"id": source_uid, "status": 200},
                )

    response.headers["Content-Type"] = "application/scim+json"
    return response


@bp.route("/<group_id>", methods=["DELETE"])
@authenticate(api_config=api_config, scope=api_config.oauth2_write_scope)
def delete_group(group_id):
    """
    Delete a Group.

    This endpoint deletes a Group.
    """
    logger.info("Deleting SCIM Group id=%s", group_id)
    with g.database.Session.begin() as session:
        principal_group: PrincipalGroupDbo = ScimGroupsService.get_group_by_id(
            session=session, source_uid=group_id
        )
        if not principal_group:
            logger.info("Cannot delete missing SCIM Group id=%s", group_id)
            error_payload = {
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                "detail": f"Group with ID {group_id} not found",
                "status": 404,
            }
            logger.debug("SCIM Group DELETE response payload: %s", error_payload)
            g.event_logger.log_event(
                asset="scim.group",
                action="delete",
                context={"id": group_id, "status": 404},
            )
            response: Response = make_response(
                jsonify(error_payload),
            )
            response.status_code = 404
        else:
            logger.debug(
                "SCIM Group DELETE resource payload: %s",
                ScimGroupsService.to_scim_payload(principal_group),
            )
            response: Response = make_response(
                jsonify(principal_group.scim_payload), 204
            )
            session.delete(principal_group)
            session.commit()
            logger.info("Deleted SCIM Group id=%s", group_id)
            g.event_logger.log_event(
                asset="scim.group",
                action="delete",
                context={"id": group_id, "status": 204},
            )

    response.headers["Content-Type"] = "application/scim+json"
    return response
