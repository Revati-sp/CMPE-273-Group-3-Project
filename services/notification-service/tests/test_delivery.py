"""Delivery states, retries, duplicates, and dead letters."""

import subprocess
import sys
import time
from pathlib import Path

import pytest
from app.main import GROUP, create_app
from engagehub_common.events import EventEnvelope, EventType
from engagehub_common.messaging.memory import InMemoryKafka
from engagehub_common.testing import auth_headers, memory_runtime
from engagehub_common.topics import COMMERCE_EVENTS, DEAD_LETTER, NOTIFICATIONS
from fastapi.testclient import TestClient

DANA = auth_headers(subject="cust-acme-dana")
ROOT = Path(__file__).resolve().parents[3]


def notification(event_id="n1", recipient="cust-acme-dana", tenant="acme", kind="order_status_changed", **payload):
    return EventEnvelope(
        event_id=event_id,
        event_type=EventType.NOTIFICATION_REQUESTED,
        conversation_id="c1",
        tenant_id=tenant,
        customer_id=recipient,
        correlation_id="corr-notify",
        producer_service="test",
        payload={"recipient_id": recipient, "kind": kind, "title": "Order update", "body": "Shipped", **payload},
    )


def publish(kafka, topic, *events):
    for event in events:
        kafka.append(topic, event.partition_key.encode(), event.to_bytes())


def wait_for(predicate, timeout=5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met in time")


@pytest.fixture
def kafka():
    return InMemoryKafka()


@pytest.fixture
def client(kafka):
    with TestClient(create_app(runtime=memory_runtime("notification-service", kafka=kafka))) as test_client:
        yield test_client


def inbox(client, headers=DANA):
    return client.get("/notifications", headers=headers).json()


def test_a_notification_is_sent_once_and_keeps_its_identity(client, kafka):
    publish(kafka, NOTIFICATIONS, notification("n1"), notification("n1"))
    wait_for(lambda: inbox(client) and inbox(client)[0]["status"] == "sent")
    time.sleep(0.05)
    rows = inbox(client)
    assert len(rows) == 1
    assert rows[0]["event_id"] == "n1"
    assert rows[0]["correlation_id"] == "corr-notify"
    assert rows[0]["attempts"] == 1
    assert client.app.state.notifier.delivered == ["n1"]


def test_temporary_delivery_failure_is_retried(client, kafka):
    client.app.state.notifier.temporary_failures = 2
    publish(kafka, NOTIFICATIONS, notification("n1"))
    wait_for(lambda: inbox(client) and inbox(client)[0]["status"] == "sent")
    assert inbox(client)[0]["attempts"] == 3
    assert client.app.state.notifier.delivered == ["n1"]


def test_permanent_failure_is_dead_lettered(client, kafka):
    publish(kafka, NOTIFICATIONS, notification("bad", kind="undeliverable"))
    wait_for(lambda: inbox(client) and inbox(client)[0]["status"] == "dead-lettered" and kafka.events(DEAD_LETTER))
    letter = kafka.events(DEAD_LETTER)[0]
    assert letter.tenant_id == "acme"
    assert letter.correlation_id == "corr-notify"
    assert letter.payload["original"]["event_id"] == "bad"


def test_a_database_failure_is_retried_and_then_dead_lettered(kafka):
    runtime = memory_runtime("notification-service", kafka=kafka)
    with TestClient(create_app(runtime=runtime)) as client:
        client.app.state.consumer.db_failures = 2
        publish(kafka, NOTIFICATIONS, notification("n1"))
        wait_for(lambda: inbox(client) and inbox(client)[0]["status"] == "sent")
        assert kafka.events(DEAD_LETTER) == []

    with TestClient(create_app(runtime=runtime)) as client:
        client.app.state.consumer.db_failures = 8
        publish(kafka, NOTIFICATIONS, notification("poison-db"))
        wait_for(lambda: kafka.events(DEAD_LETTER))
        assert all(row["id"] != "poison-db" for row in inbox(client))


def test_missing_fields_and_invalid_bytes_are_dead_lettered(client, kafka):
    broken = notification("bad")
    broken.payload.pop("title")
    publish(kafka, NOTIFICATIONS, broken, notification("good"))
    kafka.append(NOTIFICATIONS, b"bad", b"not-json")
    wait_for(lambda: [row["id"] for row in inbox(client)] == ["good"] and len(kafka.events(DEAD_LETTER)) >= 2)
    assert all(row["id"] != "bad" for row in inbox(client))


def test_an_order_event_notifies_only_that_tenant(client, kafka):
    event = EventEnvelope(
        event_id="order-1",
        event_type=EventType.RETURN_REQUESTED,
        tenant_id="acme",
        customer_id="cust-acme-dana",
        correlation_id="corr-order",
        producer_service="order-service",
        payload={"order_id": "ORD-1001", "idempotency_key": "order-1"},
    )
    other = EventEnvelope(
        event_id="order-2",
        event_type=EventType.RETURN_APPROVED,
        tenant_id="globex",
        customer_id="cust-globex-sam",
        producer_service="order-service",
        payload={"order_id": "ORD-2001"},
    )
    publish(kafka, COMMERCE_EVENTS, event, event, other)
    wait_for(lambda: len(inbox(client)) == 1)
    time.sleep(0.05)
    assert inbox(client)[0]["kind"] == "order_status_changed"
    assert inbox(client)[0]["status"] == "sent"
    globex = auth_headers(subject="cust-globex-sam", tenant="globex")
    assert [row["id"] for row in inbox(client, globex)] == ["order-2"]


def test_restart_does_not_send_the_notification_again(kafka):
    runtime = memory_runtime("notification-service", kafka=kafka)
    with TestClient(create_app(runtime=runtime)) as client:
        publish(kafka, NOTIFICATIONS, notification("n1"))
        wait_for(lambda: len(inbox(client)) == 1)
        wait_for(lambda: any(group == GROUP for group, _ in kafka.committed))
    kafka.committed.clear()
    with TestClient(create_app(runtime=runtime)) as client:
        wait_for(lambda: any(group == GROUP for group, _ in kafka.committed))
        assert len(inbox(client)) == 1
        assert inbox(client)[0]["status"] == "sent"


def test_demo_script_shows_idempotency_analytics_audit_and_dead_letter():
    completed = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "demo_event_analytics.py")],
        check=False,
        capture_output=True,
        text=True,
        cwd=ROOT,
    )
    assert completed.returncode == 0, completed.stderr
    for label in ("notification:", "duplicate:", "analytics:", "audit:", "retry:", "dead_letter:"):
        assert label in completed.stdout
