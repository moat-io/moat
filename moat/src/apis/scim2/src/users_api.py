from app_logger import Logger, get_logger
from flask import Blueprint, jsonify, make_response, request, Response, g
import json
import re
import uuid
from apis.common import authenticate

from repositories import PrincipalRepository
from models import PrincipalDbo, PrincipalGroupMemberDbo
from sqlalchemy import delete
from services.scim2 import ScimExternalIdConflictError, ScimUsersService
from .scim_api_config import api_config

logger: Logger = get_logger("scim2.users_api")
bp = Blueprint("scim2_users", __name__, url_prefix=api_config.url_prefix + "Users")

USER_FILTER_PATTERN = re.compile(
    r"^\s*([A-Za-z][A-Za-z0-9]*)\s+([A-Za-z]+)\s+(.+?)\s*$"
)


def create_id() -> str:
    return str(uuid.uuid4())


def parse_user_filter(filter_expression: str) -> tuple[str, str | bool]:
    match = USER_FILTER_PATTERN.fullmatch(filter_expression)
    if not match:
        raise ValueError("Invalid SCIM user filter")

    attribute, operator, raw_value = match.groups()
    attribute = attribute.lower()
    if attribute not in {"externalid", "username", "email", "active"}:
        raise ValueError("Unsupported SCIM user filter attribute")
    if operator.lower() != "eq":
        raise ValueError("Unsupported SCIM user filter operator")

    if attribute == "active":
        value = raw_value.lower()
        if value not in {"true", "false"}:
            raise ValueError("The active filter value must be true or false")
        return attribute, value == "true"

    try:
        value = json.loads(raw_value)
    except json.JSONDecodeError as error:
        raise ValueError("String filter values must be quoted") from error
    if not isinstance(value, str):
        raise ValueError("String filter values must be quoted")
    return attribute, value


@bp.route("", methods=["GET"])
@authenticate(api_config=api_config, scope=api_config.oauth2_read_scope)
def get_users():
    # TODO validate these
    start_index: int = int(request.args.get("startIndex", 1))
    count: int = int(request.args.get("count", 10000))
    filter_expression = request.args.get("filter")
    try:
        filter_attribute, filter_value = (
            parse_user_filter(filter_expression) if filter_expression else (None, None)
        )
    except ValueError as error:
        error_payload = {
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
            "detail": str(error),
            "status": 400,
        }
        response: Response = make_response(jsonify(error_payload), 400)
        response.headers["Content-Type"] = "application/scim+json"
        return response

    logger.info("Listing SCIM Users: startIndex=%s count=%s", start_index, count)

    with g.database.Session.begin() as session:
        user_count, users = ScimUsersService.get_users(
            session=session,
            offset=start_index - 1,
            count=count,
            filter_attribute=filter_attribute,
            filter_value=filter_value,
        )

        users = {
            "schemas": ["urn:ietf:params:scim:api:messages:2.0:ListResponse"],
            "totalResults": user_count,
            "startIndex": start_index,
            "itemsPerPage": count,
            "Resources": [ScimUsersService.to_scim_payload(u) for u in users],
        }
        logger.debug("SCIM User list response payload: %s", users)
        logger.info("Listed %s SCIM Users", user_count)
        g.event_logger.log_event(
            asset="scim.user",
            action="read",
            context={
                "operation": "list",
                "start_index": start_index,
                "count": count,
                "total_results": user_count,
                "status": 200,
            },
        )

        response: Response = make_response(
            jsonify(users),
        )
    response.headers["Content-Type"] = "application/scim+json"
    return response


@bp.route("/<user_id>", methods=["GET"])
@authenticate(api_config=api_config, scope=api_config.oauth2_read_scope)
def get_user(user_id):
    logger.info("Getting SCIM User id=%s", user_id)
    with g.database.Session.begin() as session:
        principal = ScimUsersService.get_user_by_id(session=session, source_uid=user_id)
        if not principal:
            logger.info("SCIM User not found id=%s", user_id)
            error_payload = {
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                "detail": f"User with ID {user_id} not found",
                "status": 404,
            }
            logger.debug("SCIM User GET response payload: %s", error_payload)
            g.event_logger.log_event(
                asset="scim.user",
                action="read",
                context={"id": user_id, "status": 404},
            )
            response: Response = make_response(
                jsonify(error_payload),
            )
            response.status_code = 404

        else:
            payload = ScimUsersService.to_scim_payload(principal)
            logger.debug("SCIM User GET response payload: %s", payload)
            logger.info("Retrieved SCIM User id=%s", user_id)
            g.event_logger.log_event(
                asset="scim.user",
                action="read",
                context={"id": user_id, "status": 200},
            )
            response: Response = make_response(
                jsonify(payload),
            )
    response.headers["Content-Type"] = "application/scim+json"
    return response


@bp.route("", methods=["POST"])
@authenticate(api_config=api_config, scope=api_config.oauth2_write_scope)
def create_user():
    scim_payload = request.json
    logger.info(
        "Creating SCIM User externalId=%s",
        scim_payload.get("externalId") if scim_payload else None,
    )
    logger.debug("SCIM User POST request payload: %s", scim_payload)
    source_uid = create_id()
    scim_payload = scim_payload | {"id": source_uid}  # we control the id field

    with g.database.Session.begin() as session:
        try:
            scim_payload: dict = ScimUsersService().create_user(
                session=session, scim_payload=scim_payload
            )
        except ScimExternalIdConflictError as error:
            logger.info("SCIM User creation conflict: duplicate externalId")
            logger.debug("SCIM User creation conflict details: %s", error)
            error_payload = {
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                "detail": str(error),
                "status": 409,
            }
            logger.debug("SCIM User POST response payload: %s", error_payload)
            g.event_logger.log_event(
                asset="scim.user",
                action="create",
                log="conflict",
                context={"status": 409},
            )
            response = make_response(jsonify(error_payload), 409)
        else:
            session.commit()
            logger.info("Created SCIM User id=%s", source_uid)
            logger.debug("SCIM User POST response payload: %s", scim_payload)
            g.event_logger.log_event(
                asset="scim.user",
                action="create",
                context={"id": source_uid, "status": 201},
            )
            response = make_response(jsonify(scim_payload), 201)
    response.headers["Content-Type"] = "application/scim+json"
    return response


@bp.route("/<user_id>", methods=["PUT"])
@authenticate(api_config=api_config, scope=api_config.oauth2_write_scope)
def update_user(user_id):
    scim_payload = request.json
    logger.info("Upserting SCIM User at id=%s", user_id)
    logger.debug("SCIM User PUT request payload: %s", scim_payload)

    with g.database.Session.begin() as session:
        principal: PrincipalDbo = PrincipalRepository.get_by_source_uid(
            session=session, source_uid=user_id
        )
        if not principal:
            logger.info("Cannot update missing SCIM User id=%s", user_id)
            error_payload = {
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                "detail": f"User with ID {user_id} not found",
                "status": 404,
            }
            g.event_logger.log_event(
                asset="scim.user",
                action="update",
                context={"id": user_id, "status": 404},
            )
            response = make_response(jsonify(error_payload), 404)
        else:
            source_uid = principal.source_uid
            scim_payload = scim_payload | {"id": source_uid}
            try:
                ScimUsersService.update_user(
                    session=session,
                    scim_payload=scim_payload,
                    principal=principal,
                )
            except ScimExternalIdConflictError as error:
                error_payload = {
                    "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                    "detail": str(error),
                    "status": 409,
                }
                response = make_response(jsonify(error_payload), 409)
                g.event_logger.log_event(
                    asset="scim.user",
                    action="update",
                    log="conflict",
                    context={"id": source_uid, "status": 409},
                )
            else:
                response: Response = make_response(
                    jsonify(scim_payload),
                )
                logger.debug("SCIM User PUT response payload: %s", scim_payload)
                session.commit()
                logger.info("Updated SCIM User id=%s", source_uid)
                g.event_logger.log_event(
                    asset="scim.user",
                    action="update",
                    context={"id": source_uid, "status": 200},
                )
    response.headers["Content-Type"] = "application/scim+json"
    return response


@bp.route("/<user_id>", methods=["DELETE"])
@authenticate(api_config=api_config, scope=api_config.oauth2_write_scope)
def delete_user(user_id):
    source_uid = user_id
    logger.info("Deleting SCIM User id=%s", user_id)
    with g.database.Session.begin() as session:
        principal: PrincipalDbo = PrincipalRepository.get_by_source_uid(
            session=session, source_uid=source_uid
        )
        if not principal:
            logger.info("Cannot delete missing SCIM User id=%s", user_id)
            error_payload = {
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                "detail": f"User with ID {user_id} not found",
                "status": 404,
            }
            logger.debug("SCIM User DELETE response payload: %s", error_payload)
            g.event_logger.log_event(
                asset="scim.user",
                action="delete",
                context={"id": user_id, "status": 404},
            )
            response: Response = make_response(
                jsonify(error_payload),
            )
            response.status_code = 404
        else:
            # attributes and group memberships join on fq_name without a FK, so they are not deleted with the principal
            for attribute in principal.attributes:
                session.delete(attribute)
            session.execute(
                delete(PrincipalGroupMemberDbo).where(
                    PrincipalGroupMemberDbo.member_fq_name == principal.fq_name
                )
            )
            session.delete(principal)
            session.commit()
            logger.info("Deleted SCIM User id=%s", user_id)
            g.event_logger.log_event(
                asset="scim.user",
                action="delete",
                context={"id": user_id, "status": 204},
            )
            response: Response = make_response()
            response.status_code = 204

    response.headers["Content-Type"] = "application/scim+json"
    return response
