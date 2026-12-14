from flask.testing import FlaskClient


def test_ui_errors_render_a_page(flask_test_client: FlaskClient) -> None:
    response = flask_test_client.get("/no-such-page/")

    assert response.status_code == 404
    assert response.mimetype == "text/html"
    assert "Page not found" in response.get_data(as_text=True)


def test_api_errors_stay_json(flask_test_client: FlaskClient) -> None:
    response = flask_test_client.get("/api/v1/no-such-endpoint")

    assert response.status_code == 404
    assert response.get_json()["status"] == "404"
