"""Return and refund workflow, including tenant isolation and idempotency."""

import subprocess
import sys
from pathlib import Path

import pytest
from app.main import create_app
from engagehub_common.commerce import commerce_event
from engagehub_common.events import EventType
from engagehub_common.messaging.consumer import ConsumerRunner
from engagehub_common.messaging.memory import InMemoryKafka
from engagehub_common.testing import auth_headers, memory_runtime
from engagehub_common.topics import AUDIT_EVENTS, COMMERCE_EVENTS, DEAD_LETTER
from fastapi.testclient import TestClient

DANA = auth_headers(subject="cust-acme-dana")
ALICE = auth_headers(subject="agent-acme-alice", role="agent")
SAM = auth_headers(subject="cust-globex-sam", tenant="globex")
CAROL = auth_headers(subject="agent-globex-carol", role="agent", tenant="globex")
OTHER = auth_headers(subject="cust-other", tenant="initech")
ROOT = Path(__file__).resolve().parents[3]


@pytest.fixture
def client():
    runtime = memory_runtime("order-service")
    with TestClient(create_app(runtime=runtime)) as test_client:
        test_client.kafka = runtime.kafka
        yield test_client


def _return(client, order_id="ORD-1001", key="ret-1", headers=DANA):
    return client.post(
        f"/orders/{order_id}/returns",
        json={"reason": "too small"},
        headers={**headers, "Idempotency-Key": key, "x-correlation-id": "corr-return"},
    )


def test_order_lookup_includes_status_items_payment_and_shipment(client):
    order = client.get("/orders/ORD-1001", headers=DANA).json()
    assert order["status"] == "delivered"
    assert order["payment_status"] == "paid"
    assert order["estimated_delivery"] == "2026-10-02"
    assert order["items"][0]["sku"] == "acme-tent-2p"
    assert order["shipment"]["tracking_number"] == "TRK-ACME-1001"
    listed = client.get("/orders?customer_id=cust-acme-dana", headers=ALICE).json()
    assert {row["id"] for row in listed} == {"ORD-1001", "ORD-1002"}


def test_missing_and_foreign_orders_are_rejected(client):
    assert client.get("/orders/ORD-9999", headers=DANA).status_code == 404
    assert client.get("/orders/ORD-1001", headers=SAM).status_code == 404
    assert client.get("/orders/ORD-1001", headers=CAROL).status_code == 404
    assert client.get("/orders/ORD-1001", headers=OTHER).status_code == 404
    assert client.get("/orders/ORD-1001").status_code == 401
    assert client.get("/orders", headers=OTHER).json() == []


def test_return_eligibility_idempotency_and_approval(client):
    assert _return(client, "ORD-1002").status_code == 409
    first = _return(client)
    assert first.status_code == 201
    assert first.json()["status"] == "requested"
    retry = _return(client)
    assert retry.status_code == 200 and retry.json()["id"] == first.json()["id"]
    assert _return(client, key="ret-2").status_code == 409
    assert (
        client.post(f"/returns/{first.json()['id']}/decision", json={"decision": "approve"}, headers=DANA).status_code
        == 403
    )
    assert (
        client.post(f"/returns/{first.json()['id']}/decision", json={"decision": "approve"}, headers=CAROL).status_code
        == 404
    )
    approved = client.post(
        f"/returns/{first.json()['id']}/decision",
        json={"decision": "approve", "note": "within 30 days"},
        headers=ALICE,
    )
    assert approved.status_code == 200 and approved.json()["status"] == "approved"
    events = client.kafka.events(COMMERCE_EVENTS)
    assert [event.event_type for event in events] == [EventType.RETURN_REQUESTED, EventType.RETURN_APPROVED]
    requested = events[0]
    assert requested.tenant_id == "acme"
    assert requested.correlation_id == "corr-return"
    assert requested.payload["idempotency_key"] == "ret-1"
    assert requested.event_id and requested.timestamp
    assert client.get(f"/returns/{first.json()['id']}", headers=SAM).status_code == 404
    assert client.get("/returns", headers=CAROL).json() == []
    cancelled = _return(client, "ORD-1003", key="cancel-1", headers=auth_headers(subject="cust-acme-vic"))
    assert (
        client.post(f"/returns/{cancelled.json()['id']}/cancel", headers=auth_headers(subject="cust-acme-vic")).json()[
            "status"
        ]
        == "cancelled"
    )


def test_refund_is_idempotent_and_isolated(client):
    created = _return(client)
    return_id = created.json()["id"]
    client.post(f"/returns/{return_id}/decision", json={"decision": "approve"}, headers=ALICE)
    received = client.post(f"/returns/{return_id}/receive", headers=ALICE)
    assert received.status_code == 200 and received.json()["status"] == "item_received"
    assert client.post(f"/returns/{return_id}/refunds", headers=DANA).status_code == 422
    headers = {**DANA, "Idempotency-Key": "refund-1", "x-correlation-id": "corr-refund"}
    first = client.post(f"/returns/{return_id}/refunds", headers=headers)
    retry = client.post(f"/returns/{return_id}/refunds", headers=headers)
    other = client.post(f"/returns/{return_id}/refunds", headers={**DANA, "Idempotency-Key": "refund-2"})
    assert first.status_code == 201 and first.json()["status"] == "pending"
    assert first.json()["amount"] == 189.0
    assert retry.status_code == 200 and retry.json()["id"] == first.json()["id"]
    assert other.status_code == 409
    assert client.get(f"/returns/{return_id}", headers=DANA).json()["status"] == "refund_pending"
    assert client.get(f"/refunds/{first.json()['id']}", headers=SAM).status_code == 404
    assert client.get("/refunds", headers=CAROL).json() == []
    refunds = [event for event in client.kafka.events(COMMERCE_EVENTS) if event.event_type == EventType.REFUND_CREATED]
    assert len(refunds) == 1
    assert refunds[0].tenant_id == "acme" and refunds[0].payload["idempotency_key"] == "refund-1"
    done = client.post(f"/refunds/{first.json()['id']}/complete", headers=ALICE)
    assert done.status_code == 200 and done.json()["status"] == "completed"
    assert client.get(f"/returns/{return_id}", headers=DANA).json()["status"] == "refunded"


def test_a_rejected_return_can_be_requested_again(client):
    first = _return(client, "ORD-1003", key="vic-1", headers=auth_headers(subject="cust-acme-vic"))
    assert first.status_code == 201
    rejected = client.post(
        f"/returns/{first.json()['id']}/decision", json={"decision": "reject", "note": "used"}, headers=ALICE
    )
    assert rejected.json()["status"] == "rejected"
    second = _return(client, "ORD-1003", key="vic-2", headers=auth_headers(subject="cust-acme-vic"))
    assert second.status_code == 201 and second.json()["id"] != first.json()["id"]


def test_duplicate_refund_event_is_applied_once(client):
    event = commerce_event(
        event_type=EventType.REFUND_CREATED,
        tenant_id="acme",
        correlation_id="corr-refund",
        producer_service="order-service",
        idempotency_key="refund-1",
        payload={"refund_id": "RFD-1"},
    )
    client.portal.call(client.app.state.consumer.handle_event, event, None)
    client.portal.call(client.app.state.consumer.handle_event, event, None)
    assert client.app.state.consumer.applied == 1


async def test_commerce_events_retry_and_then_dead_letter():
    kafka = InMemoryKafka()
    calls = {"n": 0}
    handled = []

    async def handler(event, _record):
        if event.payload.get("poison"):
            raise ValueError("cannot refund")
        if calls["n"] < 2:
            calls["n"] += 1
            raise ConnectionError("order database unavailable")
        handled.append(event.payload["idempotency_key"])

    producer = kafka.producer()
    good = commerce_event(
        event_type=EventType.REFUND_CREATED,
        tenant_id="acme",
        correlation_id="corr-1",
        producer_service="order-service",
        idempotency_key="refund-1",
        payload={"refund_id": "RFD-1"},
    )
    poison = commerce_event(
        event_type=EventType.REFUND_CREATED,
        tenant_id="acme",
        correlation_id="corr-2",
        producer_service="order-service",
        idempotency_key="refund-2",
        payload={"refund_id": "RFD-2", "poison": True},
    )
    await producer.publish(COMMERCE_EVENTS, good)
    await producer.publish(COMMERCE_EVENTS, poison)
    await producer.publish_raw(COMMERCE_EVENTS, b"bad", b"not-json")
    consumer = kafka.consumer([COMMERCE_EVENTS], "order-commerce")
    await consumer.start()
    runner = ConsumerRunner(
        consumer, handler, group="order-commerce", producer=producer, retry_base_seconds=0, max_attempts=4
    )
    await runner.process_once()
    assert handled == ["refund-1"]
    assert calls["n"] == 2
    reasons = [event.payload["reason"] for event in kafka.events(DEAD_LETTER)]
    assert any("handler_failed" in reason for reason in reasons)
    assert any(reason.startswith("schema_validation") for reason in reasons)


def test_demo_script_walks_search_return_and_cross_tenant_rejection():
    completed = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "demo_tenant_commerce.py")],
        check=False,
        capture_output=True,
        text=True,
        cwd=ROOT,
    )
    assert completed.returncode == 0, completed.stderr
    for label in (
        "search:",
        "product:",
        "available:",
        "order:",
        "return:",
        "approved:",
        "refund:",
        "duplicate:",
        "cross_tenant:",
    ):
        assert label in completed.stdout
    assert "404" in completed.stdout
    assert "same refund" in completed.stdout


def test_viewing_an_order_and_a_cross_tenant_read_are_audited(client):
    assert client.get("/orders/ORD-1001", headers=DANA).status_code == 200
    assert client.get("/orders/ORD-1001", headers=SAM).status_code == 404
    viewed = [item for item in client.kafka.events(AUDIT_EVENTS) if item.payload["action"] == "order.viewed"]
    rejected = [item for item in client.kafka.events(AUDIT_EVENTS) if item.payload["action"] == "cross_tenant.rejected"]
    assert viewed and viewed[0].payload["resource_type"] == "order"
    assert viewed[0].payload["resource_id"] == "ORD-1001"
    assert rejected and rejected[0].tenant_id == "globex"
