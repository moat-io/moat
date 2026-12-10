import logging
import threading

import requests
from app_logger import Logger, get_logger
from opa.models.src.opa_batch_response_model import OpaBatchResponseModel
from opa.models.src.opa_query_model import OpaQueryModel
from opa.models.src.opa_query_response_model import OpaQueryResponseModel
from opa.models.src.opa_request_model import OpaRequestModel
from opa.models.src.opa_response_model import OpaResponseModel
from pydantic import BaseModel

from .opa_client_config import OpaClientConfig

logger: Logger = get_logger("opa_client")


class OpaClient:
    def __init__(self):
        self.config = OpaClientConfig().load()
        self._thread_local = threading.local()

    def _session(self) -> requests.Session:
        session: requests.Session | None = getattr(self._thread_local, "session", None)
        if session is None:
            session = requests.Session()
            self._thread_local.session = session
        return session

    def _get_opa_url(self, path: str | None = None) -> str:
        return f"{self.config.scheme}://{self.config.hostname}:{self.config.port}{path or self.config.path}"

    def put_policy(
        self,
        policy_name: str,
        policy_content: str | None = None,
        policy_file_path: str | None = None,
    ) -> None:
        url: str = self._get_opa_url(path=f"/v1/policies/{policy_name}")

        if policy_file_path:
            with open(policy_file_path) as f:
                policy_content = f.read()

        try:
            logger.info(f"PUT Policy: OPA request: url: {url}")
            response: requests.Response = self._session().put(
                url=url, data=policy_content, timeout=float(self.config.timeout_seconds)
            )
            logger.info(
                f"PUT Policy: OPA response: status code: {response.status_code} Body: {response.text}"
            )
        except requests.RequestException as e:
            logger.exception(f"Unexpected error pushing policy to OPA: {e}")

    def authorise_request(self, request_model: BaseModel) -> bool | None:
        opa_request: OpaRequestModel = OpaRequestModel(
            input=request_model.model_dump()
        )
        return self._send_opa_authorize_request(
            url=self._get_opa_url(), opa_request=opa_request
        )

    def filter_table(
        self, username: str, database: str, schema: str, table: str
    ) -> bool | None:
        opa_request: OpaRequestModel = OpaRequestModel(
            input={
                "action": {
                    "operation": "FilterTables",
                    "resource": {
                        "table": {
                            "catalogName": database,
                            "schemaName": schema,
                            "tableName": table,
                        }
                    },
                },
                "context": {
                    "identity": {"user": username},
                    "softwareStack": {"Version": "0.1.0"},
                },
            }
        )
        return self._send_opa_authorize_request(
            url=self._get_opa_url(path="/v1/data/moat/trino/allow"),
            opa_request=opa_request,
        )

    def filter_tables_batch(
        self,
        username: str,
        tables: list[tuple[str, str, str]],
        path: str = "/v1/data/moat/trino/batch",
    ) -> list[int]:
        """
        Evaluate the FilterTables action against a batch of tables in a single
        request to OPA's batch endpoint.

        'tables' is a list of (catalog, schema, table) tuples. Returns the
        indices of the tables the policy allowed, matching the 'batch' rule in
        opa/trino/batch_mode.rego.
        """
        opa_request: OpaRequestModel = OpaRequestModel(
            input={
                "action": {
                    "operation": "FilterTables",
                    "filterResources": [
                        {
                            "table": {
                                "catalogName": catalog,
                                "schemaName": schema,
                                "tableName": table,
                            }
                        }
                        for catalog, schema, table in tables
                    ],
                },
                "context": {
                    "identity": {"user": username},
                    "softwareStack": {"Version": "0.1.0"},
                },
            }
        )

        # strict builtin errors: a failing builtin is an error, not a silent deny
        opa_response_dict: dict | None = self._send_opa_request(
            url=f"{self._get_opa_url(path=path)}?strict-builtin-errors=true",
            opa_request=opa_request,
        )
        # fail on empty: an error or an undefined decision must not read as "nothing allowed"
        if opa_response_dict is None or "result" not in opa_response_dict:
            raise RuntimeError(f"OPA batch request for user '{username}' failed or returned no result")
        return OpaBatchResponseModel(**opa_response_dict).result

    # TODO move to authz provider
    def filter_schema(self, username: str, database: str, schema: str) -> bool | None:
        opa_request: OpaRequestModel = OpaRequestModel(
            input={
                "action": {
                    "operation": "FilterSchemas",
                    "resource": {
                        "schema": {
                            "catalogName": database,
                            "schemaName": schema,
                        }
                    },
                },
                "context": {
                    "identity": {"user": username},
                    "softwareStack": {"Version": "0.1.0"},
                },
            }
        )
        return self._send_opa_authorize_request(
            url=self._get_opa_url(path="/v1/data/moat/trino/allow"),
            opa_request=opa_request,
        )

    def get_allowed_policy_actions(self, request_model: BaseModel) -> list[str]:
        opa_query: OpaQueryModel = OpaQueryModel(
            query="data.moat.authz.allowed_policy_actions = action",
            input=request_model.model_dump(),
        )
        # TODO the response here comes from user input so should be validated with pydantic
        opa_response: OpaQueryResponseModel | None = self._send_opa_query(
            url=self._get_opa_url(path="/v1/query"),
            opa_query=opa_query,
        )
        if opa_response is None or not opa_response.result:
            return []
        return opa_response.result[0].get("action", [])

    def _send_opa_authorize_request(
        self, url: str, opa_request: OpaRequestModel
    ) -> bool | None:
        opa_response_dict: dict | None = self._send_opa_request(
            url=url, opa_request=opa_request
        )
        if opa_response_dict is None:
            return None
        opa_response: OpaResponseModel = OpaResponseModel(**opa_response_dict)
        return opa_response.result

    def _send_opa_query(
        self, url: str, opa_query: OpaQueryModel
    ) -> OpaQueryResponseModel | None:
        opa_response_dict: dict | None = self._send_opa_request(
            url=url, opa_request=opa_query
        )
        if opa_response_dict is None:
            return None
        opa_response: OpaQueryResponseModel = OpaQueryResponseModel(**opa_response_dict)
        return opa_response

    def _send_opa_request(
        self, url: str, opa_request: OpaRequestModel | OpaQueryModel
    ) -> dict | None:
        opa_payload: dict = opa_request.model_dump()
        info_enabled: bool = logger.isEnabledFor(logging.INFO)
        try:
            if info_enabled:
                logger.info(f"OPA request: url: {url} payload: {opa_payload}")
            response: requests.Response = self._session().post(
                url=url, json=opa_payload, timeout=float(self.config.timeout_seconds)
            )
        except requests.RequestException as e:
            logger.exception(f"Unexpected error querying OPA: {e}")
            return None

        if response.status_code != 200:
            logger.error(
                f"OPA returned a non-200 status code: {response.status_code} Body: {response.text[:1000]}"
            )
            return None

        try:
            response_json: dict = response.json()
        except ValueError as e:
            logger.error(f"OPA returned invalid JSON: {e} Body: {response.text[:1000]}")
            return None

        if info_enabled:
            logger.info(
                f"OPA response: status code: {response.status_code} Json: {response_json} Body: {response.text}"
            )
        return response_json
