import json
from app_logger import Logger, get_logger
from flask import Blueprint, Response, abort, make_response, render_template, url_for
from flask import session as flask_session
from flask_pydantic import validate
from views.controllers import PoliciesController
from views.models import (
    AttributeListVm,
    PAGE_SIZE_OPTIONS,
    BreadcrumbsVm,
    PolicyDslVm,
    TableQueryVm,
)

from .shell import render_view

bp = Blueprint("policies", __name__, url_prefix="/policies")

logger: Logger = get_logger("views.policy")

DEFAULT_SORT_KEY: str = "name"


@bp.route("/", methods=["GET"])
@validate()
def index(query: TableQueryVm):
    query.sort_key = query.sort_key or DEFAULT_SORT_KEY

    return render_view(
        "partials/policies/policies-search.html",
        query_state=query,
        breadcrumbs=BreadcrumbsVm(items=["Policies"]),
        page_size_options=PAGE_SIZE_OPTIONS,
        initial_load=True,
    )


@bp.route("/table", methods=["GET"])
@validate()
def policies_table(query: TableQueryVm):
    query.sort_key = query.sort_key or DEFAULT_SORT_KEY
    term: str = query.search_term.lower()
    policies = sorted(
        (
            policy
            for policy in PoliciesController.get_all_policies()
            if term in policy.policy_name.lower() or term in policy.file_path.lower()
        ),
        key=lambda policy: policy.policy_name,
        reverse=not query.sort_ascending,
    )

    query.record_count = len(policies)
    start: int = query.page_number * query.page_size
    policies = policies[start : start + query.page_size]
    response: Response = make_response(
        render_template(
            template_name_or_list="partials/policies/policies-table.html",
            policies=policies,
            policy_count=len(policies),
            query_state=query,
            page_size_options=PAGE_SIZE_OPTIONS,
        )
    )
    response.headers.set("HX-Trigger-After-Swap", "initialiseFlowbite")
    response.headers.set("HX-Push-Url", query.view_url(url_for("policies.index")))
    return response


@bp.route("/<policy_id>/detail-modal", methods=["GET"])
@validate()
def get_policy_modal(policy_id: str):
    policy = PoliciesController.get_by_id(policy_id=policy_id)

    if not policy:
        abort(404, "Policy not found")

    response: Response = make_response(
        render_template(
            template_name_or_list="partials/policies/policy-detail-modal.html",
            policy=policy,
        )
    )
    response.headers.set(
        "HX-Trigger-After-Settle",
        json.dumps({"load_codemirror": {"readonly": "True"}}),
    )

    return response
