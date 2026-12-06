"""Idempotent commerce, notification, and failure metrics."""

import time

import pytest
from app.main import create_app
from engagehub_common.events import EventEnvelope, EventType
from engagehub_common.testing import auth_headers, memory_runtime
from engagehub_common.topics import ANALYTICS
from fastapi.testclient import TestClient

ACME = auth_headers(subject="admin-acme", role="admin")
GLOBEX = auth_headers(subject="admin-globex", role="admin", tenant="globex")


def event(event_type, event_id, tenant="acme", **payload):
    return EventEnvelope(
        event_id=event_id,
        event_type=event_type,
        conversation_id="c1",
        tenant_id=tenant,
        producer_service="test",
        payload=payload,
    )


@pytest.fixture
def client():
    runtime = memory_runtime("analytics-service")
    with TestClient(create_app(runtime=runtime)) as test_client:
        test_client.kafka = runtime.kafka
        yield test_client


def publish(client, *events):
    for item in events:
        client.kafka.append(ANALYTICS, item.partition_key.encode(), item.to_bytes())


def overview(client, headers=ACME):
    return client.get("/analytics/overview", headers=headers).json()


def wait_for(predicate, timeout=3):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met in time")


def test_commerce_escalation_and_response_metrics_count_once(client):
    publish(
        client,
        event(EventType.RETURN_REQUESTED, "r1", order_id="ORD-1001"),
        event(EventType.RETURN_REQUESTED, "r1", order_id="ORD-1001"),
        event(EventType.HANDOFF_REQUESTED, "h1", reason="customer_request"),
        event(EventType.AGENT_ROUTED, "a1", intent="order", agent="order_tracking", response_seconds=2),
        event(EventType.AGENT_ROUTED, "a2", intent="order", agent="order_tracking", response_seconds=4),
        event(EventType.RETURN_REQUESTED, "g1", tenant="globex", order_id="ORD-2001"),
        event(EventType.SESSION_MIGRATED, "done"),
    )
    wait_for(
        lambda: overview(client)["session_handovers"] == 1 and overview(client, GLOBEX)["order_return_events"] == 1
    )
    data = overview(client)
    assert data["order_return_events"] == 1
    assert data["duplicates_prevented"] >= 1
    assert data["escalations"] == 1
    assert data["messages_by_agent"] == {"order_tracking": 2}
    assert data["average_response_seconds"] == 3
    assert data["session_handovers"] == 1
    assert overview(client, GLOBEX)["escalations"] == 0


def test_notification_outcomes_and_dead_letters(client):
    publish(
        client,
        event(EventType.NOTIFICATION_OUTCOME, "s1", status="sent", kind="order_status_changed"),
        event(EventType.NOTIFICATION_OUTCOME, "f1", status="failed", kind="order_status_changed"),
        event(EventType.NOTIFICATION_OUTCOME, "d1", status="dead-lettered", kind="undeliverable"),
        event(EventType.DEAD_LETTER, "dlq-1", source_topic="chat.notifications", reason="handler_failed"),
    )
    wait_for(lambda: overview(client)["dead_letter_count"] == 1)
    data = overview(client)
    assert data["retry_count"] == 1
    assert data["failed_events"] == 1
    assert data["notification_success_rate"] == 0.5
