from flask import Blueprint, Response, g, make_response, render_template, request, url_for
from flask_pydantic import validate

from views.controllers import WorkflowsController, build_graph
from views.models import PAGE_SIZE_OPTIONS, BreadcrumbsVm, TableQueryVm

from .shell import render_view

bp = Blueprint("workflows", __name__, url_prefix="/workflows")

STATUSES: list[str] = ["queued", "running", "success", "skipped", "failure"]


@bp.route("/", methods=["GET"])
@validate()
def index(query: TableQueryVm):
    with g.database.Session.begin() as session:
        definitions: list[dict] = WorkflowsController.get_definitions(session=session)
        return render_view(
            "partials/workflows/workflows-search.html",
            definitions=definitions,
            graph=build_graph(definitions),
            query_state=query,
            breadcrumbs=BreadcrumbsVm(items=["Admin", "Workflows"]),
            statuses=STATUSES,
            page_size_options=PAGE_SIZE_OPTIONS,
            initial_load=True,
        )


@bp.route("/table", methods=["GET"])
@validate()
def workflows_table(query: TableQueryVm):
    with g.database.Session.begin() as session:
        execution_count, executions = WorkflowsController.get_executions_paginated(
            session=session,
            page_number=query.page_number,
            page_size=query.page_size,
            search_term=query.search_term,
            statuses=query.status,
        )
        query.record_count = execution_count
        response: Response = make_response(
            render_template(
                "partials/workflows/workflows-table.html",
                executions=executions,
                query_state=query,
                page_size_options=PAGE_SIZE_OPTIONS,
                statuses=STATUSES,
            )
        )
    # the table refreshes itself while runs are in flight; those polls must not
    # add a browser history entry every few seconds
    if request.headers.get("X-Moat-Poll") != "true":
        response.headers.set("HX-Push-Url", query.view_url(url_for("workflows.index")))
    return response


@bp.route("/runs/<int:execution_id>/steps", methods=["GET"])
def run_steps(execution_id: int):
    with g.database.Session.begin() as session:
        return render_template(
            "partials/workflows/workflow-run-steps.html",
            steps=WorkflowsController.get_steps(session=session, execution_id=execution_id),
        )
