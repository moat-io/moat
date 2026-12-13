from flask import (
    Blueprint,
    Response,
    g,
    make_response,
    render_template,
    send_file,
    abort,
    url_for,
)
from flask_pydantic import validate

from views.controllers import BundlesController
from views.models import BreadcrumbsVm, TableQueryVm

from .shell import render_view

bp = Blueprint("bundles", __name__, url_prefix="/bundles")

DEFAULT_SORT_KEY: str = "record_updated_date"
SCOPE_PLATFORM: str = "platform"
SCOPE_ALL: str = "all"


@bp.route("/", methods=["GET"])
@validate()
def index(query: TableQueryVm):
    if not query.sort_key:
        # newest bundles first unless a column header asked otherwise
        query.sort_key, query.sort_ascending = DEFAULT_SORT_KEY, False
    query.scope = (
        query.scope if query.scope in {SCOPE_PLATFORM, SCOPE_ALL} else SCOPE_ALL
    )
    breadcrumbs: BreadcrumbsVm = BreadcrumbsVm(items=["Admin", "OPA Bundles"])
    return render_view(
        "partials/bundles/bundles-search.html",
        query_state=query,
        breadcrumbs=breadcrumbs,
    )


@bp.route("/table", methods=["GET"])
@validate()
def bundles_table(query: TableQueryVm):
    if not query.sort_key:
        # newest bundles first unless a column header asked otherwise
        query.sort_key, query.sort_ascending = DEFAULT_SORT_KEY, False
    query.scope = (
        query.scope if query.scope in {SCOPE_PLATFORM, SCOPE_ALL} else SCOPE_ALL
    )

    with g.database.Session.begin() as session:
        if query.scope == SCOPE_PLATFORM:
            bundle_count, bundles = BundlesController.get_latest_by_platform_paginated(
                session=session,
                page_number=query.page_number,
                page_size=query.page_size,
                search_term=query.search_term,
            )
        else:
            bundle_count, bundles = BundlesController.get_all_bundles_paginated(
                session=session,
                sort_col_name=query.sort_key,
                sort_ascending=query.sort_ascending,
                page_number=query.page_number,
                page_size=query.page_size,
                search_term=query.search_term,
            )

    query.record_count = bundle_count
    response: Response = make_response(
        render_template(
            template_name_or_list="partials/bundles/bundles-table.html",
            bundles=bundles,
            bundle_count=bundle_count,
            query_state=query,
        )
    )
    response.headers.set("HX-Trigger-After-Swap", "initialiseFlowbite")
    response.headers.set("HX-Push-Url", query.view_url(url_for("bundles.index")))
    return response


@bp.route("/<int:bundle_id>/download", methods=["GET"])
def download(bundle_id: int):
    with g.database.Session.begin() as session:
        bundle = BundlesController.get_bundle_by_id(
            session=session, bundle_id=bundle_id
        )

        if bundle and bundle.bundle_path:
            return send_file(
                bundle.bundle_path,
                as_attachment=True,
                download_name=f"{bundle.e_tag}.tar.gz",
            )

        abort(404, "Bundle not found")
