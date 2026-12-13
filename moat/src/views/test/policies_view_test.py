from urllib.parse import parse_qs, urlsplit

from flask.testing import FlaskClient


def test_policies_table_pushes_view_state(
    flask_test_client: FlaskClient, monkeypatch
) -> None:
    from views.controllers import PoliciesController

    monkeypatch.setattr(PoliciesController, "get_all_policies", lambda: [])

    response = flask_test_client.get(
        "/policies/table?search_term=mask&page_number=1&page_size=10",
        headers={"HX-Request": "true"},
    )

    assert response.status_code == 200
    pushed_url = response.headers["HX-Push-Url"]
    assert urlsplit(pushed_url).path == "/policies/"
    assert parse_qs(urlsplit(pushed_url).query) == {
        "search_term": ["mask"],
        "sort_key": ["name"],
        "sort_ascending": ["true"],
        "page_number": ["1"],
        "page_size": ["10"],
    }


def test_policies_table_searches_sorts_and_pages(
    flask_test_client: FlaskClient, monkeypatch
) -> None:
    from views.controllers import PoliciesController
    from views.models import PolicyDslVm

    monkeypatch.setattr(
        PoliciesController,
        "get_all_policies",
        lambda: [
            PolicyDslVm(file_path=f"rego/{name}.rego", policy_dsl="package x")
            for name in ["row_filter", "column_mask", "table_mask", "admin"]
        ],
    )

    response = flask_test_client.get(
        "/policies/table?search_term=MASK&sort_ascending=false&page_size=1&page_number=1",
        headers={"HX-Request": "true"},
    )

    body = response.get_data(as_text=True)
    # "Table Mask" then "Column Mask" descending; page 1 of size 1 is the second
    assert "Column Mask" in body
    assert "Table Mask" not in body
    assert "Row Filter" not in body


def test_policies_editor_is_read_only(flask_test_client: FlaskClient, monkeypatch) -> None:
    from views.controllers import PoliciesController
    from views.models import PolicyDslVm

    monkeypatch.setattr(
        PoliciesController,
        "get_by_id",
        lambda policy_id: PolicyDslVm(file_path="rego/a.rego", policy_dsl="x" * 50_000),
    )

    response = flask_test_client.get("/policies/abc/detail-modal")

    # the DSL travels in the page body, never in a header
    assert response.headers["HX-Trigger-After-Settle"] == '{"load_codemirror": {"readonly": "True"}}'


def test_policies_index_without_htmx_returns_the_page_shell(
    flask_test_client: FlaskClient,
) -> None:
    response = flask_test_client.get("/policies/?search_term=mask")

    body = response.get_data(as_text=True)
    assert "<!doctype html>" in body
    assert 'hx-get="/policies/?search_term=mask"' in body
