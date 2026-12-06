"""Tenant-scoped catalog search, visibility, and product events."""

import pytest
from app.main import create_app
from engagehub_common.commerce import commerce_event
from engagehub_common.events import EventType
from engagehub_common.testing import auth_headers, memory_runtime
from engagehub_common.topics import AUDIT_EVENTS, COMMERCE_EVENTS
from fastapi.testclient import TestClient

ACME = auth_headers(subject="cust-acme-dana")
GLOBEX = auth_headers(subject="cust-globex-sam", tenant="globex")
OTHER = auth_headers(subject="cust-other", tenant="initech")
ALICE = auth_headers(subject="agent-acme-alice", role="agent")


@pytest.fixture
def client():
    runtime = memory_runtime("product-service")
    with TestClient(create_app(runtime=runtime)) as test_client:
        test_client.kafka = runtime.kafka
        yield test_client


def test_search_filters_sorts_and_paginates(client):
    page = client.get("/products?category=camping&sort=price&direction=asc&limit=1&offset=0", headers=ACME)
    assert page.status_code == 200
    assert page.headers["x-total-count"] == "3"
    assert page.json()[0]["name"] == "Ridgeline 20F Sleeping Bag"
    second = client.get("/products?category=camping&sort=price&direction=asc&limit=1&offset=1", headers=ACME)
    assert second.json()[0]["name"] == "Trailhead 2-Person Tent"
    priced = client.get("/products?min_price=300&max_price=400", headers=ACME).json()
    assert [item["name"] for item in priced] == ["Basecamp 4-Person Tent"]
    out = client.get("/products?in_stock=false", headers=ACME).json()
    assert [item["name"] for item in out] == ["Switchback 45L Backpack"]
    assert out[0]["available"] is False


def test_empty_search_and_unknown_product(client):
    assert client.get("/products?q=zzzz", headers=ACME).json() == []
    assert client.get("/products?q=zzzz", headers=ACME).headers["x-total-count"] == "0"
    assert client.get("/products/does-not-exist", headers=ACME).status_code == 404
    assert client.get("/products/does-not-exist/availability", headers=ACME).status_code == 404


def test_availability_and_recommendations_stay_inside_the_tenant(client):
    boots = client.get("/products/acme-boots/availability", headers=ACME).json()
    assert boots == {"id": "acme-boots", "available": True, "stock": 30, "price": 149.0}
    assert client.get("/products/acme-boots/availability", headers=GLOBEX).status_code == 404
    assert client.get("/products/acme-boots/availability", headers=OTHER).status_code == 404
    recommended = client.get("/products/recommendations?limit=10", headers=ACME).json()
    assert recommended[0]["name"] == "Summit Hiking Boots"
    assert all(item["available"] and item["visible"] for item in recommended)
    assert all(not item["id"].startswith("globex") for item in recommended)
    categories = {row["category"] for row in client.get("/products/categories", headers=ACME).json()}
    assert "internal" not in categories
    assert "camping" in categories


def test_hidden_products_are_visible_only_to_tenant_staff(client):
    assert client.get("/products/acme-internal-kit", headers=ACME).status_code == 404
    assert client.get("/products?q=staff", headers=ACME).json() == []
    assert client.get("/products/acme-internal-kit", headers=GLOBEX).status_code == 404
    found = client.get("/products?q=staff", headers=ALICE).json()
    assert [item["id"] for item in found] == ["acme-internal-kit"]
    assert client.get("/products/acme-internal-kit", headers=ALICE).status_code == 200


def test_catalog_changes_publish_tenant_scoped_events(client):
    created = client.post(
        "/products",
        json={"id": "acme-lantern", "name": "Trail Lantern", "category": "camping", "price": 39.0, "stock": 8},
        headers={**ALICE, "x-correlation-id": "corr-lantern"},
    )
    assert created.status_code == 201
    assert (
        client.post(
            "/products",
            json={"id": "acme-lantern", "name": "Trail Lantern", "category": "camping", "price": 39.0, "stock": 8},
            headers=ALICE,
        ).status_code
        == 409
    )
    assert (
        client.post(
            "/products",
            json={"name": "Nope", "category": "camping", "price": 1, "stock": 1},
            headers=ACME,
        ).status_code
        == 403
    )
    updated = client.patch("/products/acme-lantern", json={"price": 35.0}, headers=ALICE)
    assert updated.status_code == 200 and updated.json()["price"] == 35.0
    stock = client.post("/products/acme-lantern/inventory", json={"stock": 4}, headers=ALICE)
    assert stock.json()["stock"] == 4
    again = client.post("/products/acme-lantern/inventory", json={"stock": 4}, headers=ALICE)
    assert again.status_code == 200
    events = client.kafka.events(COMMERCE_EVENTS)
    kinds = [event.event_type for event in events]
    assert kinds == [
        EventType.PRODUCT_CREATED,
        EventType.PRODUCT_UPDATED,
        EventType.PRODUCT_INVENTORY_UPDATED,
    ]
    created_event = events[0]
    assert created_event.tenant_id == "acme"
    assert created_event.correlation_id == "corr-lantern"
    assert created_event.event_id
    assert created_event.timestamp
    assert created_event.payload["idempotency_key"] == "product:acme-lantern:created"
    assert client.get("/products/acme-lantern", headers=GLOBEX).status_code == 404


def test_a_failed_publish_does_not_save_the_product(client):
    client.kafka.fail_publishes = 1
    response = client.post(
        "/products",
        json={"id": "acme-stove", "name": "Camp Stove", "category": "camping", "price": 59.0, "stock": 2},
        headers=ALICE,
    )
    assert response.status_code == 503
    assert client.get("/products/acme-stove", headers=ALICE).status_code == 404


def test_a_redelivered_product_event_is_applied_once(client):
    event = commerce_event(
        event_type=EventType.PRODUCT_CREATED,
        tenant_id="acme",
        correlation_id="corr-1",
        producer_service="product-service",
        idempotency_key="product:acme-lantern:created",
        payload={"product_id": "acme-lantern"},
    )
    missing = commerce_event(
        event_type=EventType.PRODUCT_UPDATED,
        tenant_id="acme",
        correlation_id="corr-2",
        producer_service="product-service",
        idempotency_key="",
        payload={"product_id": "acme-lantern"},
    )
    missing.payload["idempotency_key"] = ""
    client.portal.call(client.app.state.consumer.handle_event, event, None)
    client.portal.call(client.app.state.consumer.handle_event, event, None)
    assert client.app.state.consumer.applied == 1
    with pytest.raises(Exception, match="idempotency key"):
        client.portal.call(client.app.state.consumer.handle_event, missing, None)


def test_a_product_view_and_a_cross_tenant_rejection_are_audited(client):
    assert client.get("/products/acme-tent-2p", headers=ACME).status_code == 200
    assert client.get("/products/acme-tent-2p", headers=GLOBEX).status_code == 404
    actions = [item.payload["action"] for item in client.kafka.events(AUDIT_EVENTS)]
    assert "product.viewed" in actions
    rejected = next(
        item for item in client.kafka.events(AUDIT_EVENTS) if item.payload["action"] == "cross_tenant.rejected"
    )
    assert rejected.tenant_id == "globex"
    assert rejected.payload["resource_type"] == "product"
    assert "password" not in rejected.payload["details"]
