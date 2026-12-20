from database import Database
from flask.testing import FlaskClient
from models import ResourceAttributeDbo, ResourceDbo


def test_resource_detail_shows_object_record_attributes_and_history(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    with database_empty.Session.begin() as session:
        resource = ResourceDbo(
            fq_name="catalog.schema.detail_table",
            platform="trino",
            object_type="table",
        )
        session.add(resource)
        session.flush()
        resource_id = resource.id

        attribute = ResourceAttributeDbo(
            fq_name=resource.fq_name,
            attribute_key="Owner",
            attribute_value="Analytics",
        )
        session.add(attribute)

    response = flask_test_client.get(
        f"/resources/{resource_id}/detail", headers={"HX-Request": "true"}
    )

    assert response.status_code == 200
    response_text = response.get_data(as_text=True)
    assert "Object details" in response_text
    assert "Platform" in response_text
    assert "trino" in response_text
    assert "Database" in response_text
    assert "catalog" in response_text
    assert "Schema" in response_text
    assert "detail_table" in response_text
    assert "Record details" in response_text
    assert "Created" in response_text
    assert "Updated" in response_text
    assert "Attributes" in response_text
    assert "Owner" in response_text
    assert "Analytics" in response_text
    assert "Attribute history" in response_text
    assert "Added" in response_text
    assert 'class="full-timestamp" data-time="' in response_text
    assert 'class="timeago" data-time="' in response_text
    assert "HX-Trigger-After-Swap" not in response.headers


def test_resource_table_has_detail_button_for_each_row(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    with database_empty.Session.begin() as session:
        resource = ResourceDbo(
            fq_name="catalog.schema.detail_table",
            platform="trino",
            object_type="table",
        )
        session.add(resource)
        session.flush()
        resource_id = resource.id

    response = flask_test_client.get("/resources/table?scope=tables")

    assert response.status_code == 200
    response_text = response.get_data(as_text=True)
    assert f'id="resource-detail-button-{resource_id}"' in response_text
    assert f'hx-get="/resources/{resource_id}/detail"' in response_text


def test_resource_detail_returns_404_for_missing_resource(
    flask_test_client: FlaskClient, database_empty: Database
) -> None:
    response = flask_test_client.get("/resources/999999/detail")

    assert response.status_code == 404
