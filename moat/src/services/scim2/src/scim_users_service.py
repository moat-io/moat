from typing import Tuple
import copy
from app_logger import Logger, get_logger
from models import PrincipalDbo, PrincipalAttributeDbo
from sqlalchemy import func
from .scim_config import ScimConfig
from .scim_service_base import ScimServiceBase

logger: Logger = get_logger("scim2.service.users")
scim_config = ScimConfig.load()


class ScimExternalIdConflictError(Exception):
    """Raised when a SCIM User conflicts with an existing externalId or fq_name."""


class ScimUsersService(ScimServiceBase):
    USER_SCHEMA = "urn:ietf:params:scim:schemas:core:2.0:User"
    MOATIO_USER_SCHEMA = "urn:ietf:params:scim:schemas:extension:moatio:2.0:User"
    USER_PAYLOAD_TEMPLATE = {
        "schemas": [USER_SCHEMA, MOATIO_USER_SCHEMA],
        "id": None,
        "externalId": None,
        "userName": None,
        "name": {"givenName": None, "familyName": None},
        "email": None,
        "active": None,
        MOATIO_USER_SCHEMA: {
            "attributes": [],
            "trinoUsername": None,
            "entraObjectId": None,
            "redshiftUsername": None,
        },
    }

    @staticmethod
    def get_users(
        session,
        offset: int,
        count: int,
        filter_attribute: str | None = None,
        filter_value: str | bool | None = None,
    ) -> Tuple[int, list[PrincipalDbo]]:
        query = session.query(PrincipalDbo)
        if filter_attribute is not None:
            attribute_columns = {
                "externalid": PrincipalDbo.external_id,
                "username": PrincipalDbo.user_name,
                "email": PrincipalDbo.email,
                "active": PrincipalDbo.active,
            }
            column = attribute_columns[filter_attribute]
            if filter_attribute == "active":
                query = query.filter(column == filter_value)
            else:
                query = query.filter(func.lower(column) == str(filter_value).lower())

        total_count: int = query.count()
        users: list[PrincipalDbo] = query.offset(offset).limit(count).all()
        return total_count, users

    @staticmethod
    def to_scim_payload(principal: PrincipalDbo) -> dict:
        """Rebuild a SCIM User from its normalized database fields."""
        payload = copy.deepcopy(ScimUsersService.USER_PAYLOAD_TEMPLATE)
        payload.update(
            {
                "id": principal.source_uid,
                "externalId": principal.external_id,
                "userName": principal.user_name,
                "name": {
                    "givenName": principal.first_name,
                    "familyName": principal.last_name,
                },
                "email": principal.email,
                "active": principal.active,
            }
        )
        payload[ScimUsersService.MOATIO_USER_SCHEMA]["attributes"] = [
            {
                "Key": attribute.attribute_key,
                "Values": (
                    attribute.attribute_value.split(",")
                    if attribute.attribute_value is not None
                    else []
                ),
            }
            for attribute in principal.attributes
        ]
        identity_fields = ScimUsersService.get_scim_identity_fields(principal)
        payload[ScimUsersService.MOATIO_USER_SCHEMA].update(
            {key: value for key, value in identity_fields.items() if value is not None}
        )
        for key, value in identity_fields.items():
            if value is None:
                payload[ScimUsersService.MOATIO_USER_SCHEMA].pop(key)
        if principal.email is None:
            payload.pop("email")
        if principal.user_name is None:
            payload.pop("userName")
        if principal.active is None:
            payload.pop("active")
        if principal.first_name is None:
            payload["name"].pop("givenName")
        if principal.last_name is None:
            payload["name"].pop("familyName")
        if not payload["name"]:
            payload.pop("name")
        return payload

    @staticmethod
    def get_scim_identity_fields(principal: PrincipalDbo) -> dict[str, str | None]:
        return {
            "trinoUsername": principal.trino_username,
            "entraObjectId": principal.entra_object_id,
            "redshiftUsername": principal.redshift_username,
        }

    @staticmethod
    def set_scim_identity_fields(
        principal: PrincipalDbo,
        trino_username: str | None,
        entra_object_id: str | None,
        redshift_username: str | None,
    ) -> None:
        principal.trino_username = trino_username
        principal.entra_object_id = entra_object_id
        principal.redshift_username = redshift_username

    @staticmethod
    def get_user_by_id(session, source_uid: str) -> PrincipalDbo:
        return (
            session.query(PrincipalDbo)
            .filter(PrincipalDbo.source_uid == source_uid)
            .first()
        )

    @staticmethod
    def create_user(session, scim_payload: dict) -> dict:
        principal = ScimUsersService.update_user(
            session=session,
            scim_payload=scim_payload,
            principal=PrincipalDbo(),
        )

        session.add(principal)
        for attribute in principal.attributes:
            session.add(attribute)

        return scim_payload

    @staticmethod
    def update_user(
        session, principal: PrincipalDbo, scim_payload: dict
    ) -> PrincipalDbo:
        fq_name = ScimServiceBase._get_jsonpath_attribute(
            scim_payload, scim_config.principal_fq_name_jsonpath
        )
        external_id = scim_payload.get("externalId")

        external_query = session.query(PrincipalDbo).filter(
            PrincipalDbo.external_id == external_id
        )
        fq_name_query = session.query(PrincipalDbo).filter(
            PrincipalDbo.fq_name == fq_name
        )
        if principal.principal_id is not None:
            external_query = external_query.filter(
                PrincipalDbo.principal_id != principal.principal_id
            )
            fq_name_query = fq_name_query.filter(
                PrincipalDbo.principal_id != principal.principal_id
            )

        if external_id is not None and external_query.first() is not None:
            raise ScimExternalIdConflictError(
                f"User with externalId {external_id} already exists"
            )
        if fq_name is not None and fq_name_query.first() is not None:
            raise ScimExternalIdConflictError(
                f"User with fq_name {fq_name} already exists"
            )

        principal.fq_name = fq_name

        principal.first_name = ScimServiceBase._get_jsonpath_attribute(
            scim_payload, scim_config.principal_first_name_jsonpath
        )

        principal.last_name = ScimServiceBase._get_jsonpath_attribute(
            scim_payload, scim_config.principal_last_name_jsonpath
        )

        principal.user_name = ScimServiceBase._get_jsonpath_attribute(
            scim_payload, scim_config.principal_user_name_jsonpath
        )

        principal.email = ScimServiceBase._get_jsonpath_attribute(
            scim_payload, scim_config.principal_email_jsonpath
        )

        principal.source_uid = ScimServiceBase._get_jsonpath_attribute(
            scim_payload, scim_config.principal_source_uid_jsonpath
        )

        principal.active = ScimServiceBase._get_jsonpath_attribute(
            scim_payload, scim_config.principal_active_jsonpath
        )

        moatio_user = scim_payload.get(ScimUsersService.MOATIO_USER_SCHEMA, {})
        principal.external_id = scim_payload.get("externalId")
        ScimUsersService.set_scim_identity_fields(
            principal=principal,
            trino_username=moatio_user.get("trinoUsername"),
            entra_object_id=moatio_user.get("entraObjectId"),
            redshift_username=moatio_user.get("redshiftUsername"),
        )

        principal.source_type = ScimUsersService.SOURCE_TYPE
        principal.scim_payload = scim_payload

        # attributes
        if scim_config.principal_attributes_jsonpath:
            ScimUsersService._merge_attributes_on_principal(
                session=session, principal=principal, scim_payload=scim_payload
            )

        # entitlements
        ScimUsersService._merge_entitlements_on_principal(
            principal=principal, scim_payload=scim_payload
        )

        return principal

    @staticmethod
    def _merge_attributes_on_principal(
        session, principal: PrincipalDbo, scim_payload: dict
    ) -> None:
        attributes: dict | list = (
            ScimServiceBase._get_jsonpath_attribute(
                # TODO: HACK: Fix this
                copy.deepcopy(scim_payload),
                scim_config.principal_attributes_jsonpath,
            )
            or {}
        )

        if isinstance(attributes, list):
            attributes = {item["Key"]: item.get("Values", []) for item in attributes}
        elif not isinstance(attributes, dict):
            raise TypeError(
                "SCIM attributes must be an object or a list of key/value objects"
            )

        for attribute_key, attribute_value in attributes.items():
            if isinstance(attribute_value, list):  # flatten
                attributes[attribute_key] = ",".join([a for a in attribute_value])

        # diff against existing attrs on the principal
        scim_attributes = [(k, v) for k, v in attributes.items()]
        principal_attributes = [
            (a.attribute_key, a.attribute_value) for a in principal.attributes
        ]

        # delete the removed attributes
        [
            session.delete(pa)
            for pa in principal.attributes
            if (pa.attribute_key, pa.attribute_value) not in scim_attributes
        ]

        added_attributes = [a for a in scim_attributes if a not in principal_attributes]

        for attribute_key, attribute_value in added_attributes:
            attribute: PrincipalAttributeDbo = PrincipalAttributeDbo()
            attribute.fq_name = principal.fq_name
            attribute.attribute_key = attribute_key
            attribute.attribute_value = attribute_value
            principal.attributes.append(attribute)

    @staticmethod
    def _merge_entitlements_on_principal(
        principal: PrincipalDbo, scim_payload: dict
    ) -> None:
        entitlements: list[str] | str = (
            ScimServiceBase._get_jsonpath_attribute(
                scim_payload,
                scim_config.principal_entitlements_jsonpath,
            )
            or []
        )

        if not isinstance(entitlements, list):
            entitlements = [entitlements]

        # nothing really required here as they are on the same object
        principal.entitlements = list(set(entitlements))
