from typing import Literal
from urllib.parse import urlencode

from flask import Blueprint, Response, g, make_response, render_template, url_for
from flask_pydantic import validate
from pydantic import BaseModel, Field

from views.controllers import EtagsController
from views.models import BreadcrumbsVm

from .shell import render_view

bp = Blueprint("etags", __name__, url_prefix="/etags")


class EtagCompareQueryVm(BaseModel):
    platform: str | None = None
    action: str | None = None
    from_id: int | None = None
    to_id: int | None = None
    change: Literal["added", "removed"] = "added"
    page_number: int = Field(default=0, ge=0)
    page_size: int = Field(default=50, ge=1, le=500)


def _comparison(session, query: EtagCompareQueryVm) -> dict:
    """Everything both templates need; fills in the scope and the two snapshots when not given."""
    scopes = EtagsController.get_scopes(session=session)
    state = next(
        (s for s in scopes if (s.platform, s.action) == (query.platform, query.action)),
        scopes[0] if scopes else None,
    )
    snapshots: list[dict] = [] if state is None else EtagsController.get_snapshots(session=session, state=state)
    if state is not None:
        query.platform, query.action = state.platform, state.action
    # default: what the latest evaluation changed
    if query.to_id is None and snapshots:
        query.to_id = snapshots[0]["snapshot"].id
    if query.from_id is None and snapshots:
        query.from_id = snapshots[min(1, len(snapshots) - 1)]["snapshot"].id

    comparison: dict | None = None
    error: str | None = None
    if query.from_id is not None and query.to_id is not None:
        try:
            comparison = EtagsController.compare(
                session=session,
                from_id=query.from_id,
                to_id=query.to_id,
                change=query.change,
                page_number=query.page_number,
                page_size=query.page_size,
            )
        except ValueError as e:
            # expired, corrupted or unknown snapshot
            error = str(e)
    return {
        "scopes": scopes,
        "snapshots": snapshots,
        "comparison": comparison,
        "error": error,
        "query": query,
    }


def _view_url(query: EtagCompareQueryVm) -> str:
    return f"{url_for('etags.index')}?{urlencode(query.model_dump(exclude_none=True))}"


@bp.route("/", methods=["GET"])
@validate()
def index(query: EtagCompareQueryVm):
    with g.database.Session.begin() as session:
        return render_view(
            "partials/etags/etags-page.html",
            breadcrumbs=BreadcrumbsVm(items=["Admin", "ETag Comparison"]),
            **_comparison(session, query),
        )


@bp.route("/compare", methods=["GET"])
@validate()
def compare(query: EtagCompareQueryVm):
    with g.database.Session.begin() as session:
        response: Response = make_response(
            render_template("partials/etags/etags-compare.html", **_comparison(session, query))
        )
    response.headers.set("HX-Push-Url", _view_url(query))
    return response
