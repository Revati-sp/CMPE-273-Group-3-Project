"""Audit schema, secret redaction, and commerce actions."""

import time

import pytest
from app.main import create_app
from engagehub_common.events import EventEnvelope, EventType
from engagehub_common.testing import auth_headers, memory_runtime
from engagehub_common.topics import AUDIT_EVENTS, COMMERCE_EVENTS, ESCALATIONS, SESSION_EVENTS
from fastapi.testclient import TestClient

ACME = auth_headers(subject="admin-acme", role="admin")
GLOBEX = auth_headers(subject="admin-globex", role="admin", tenant="globex")


def envelope(event_type, event_id, topic_tenant="acme", **payload):
    return EventEnvelope(
        event_id=event_id,
        event_type=event_type,
        conversation_id="c1",
        tenant_id=topic_tenant,
        correlation_id="corr-audit",
        producer_service="test",
        payload=payload,
    )


@pytest.fixture
def client():
    runtime = memory_runtime("audit-service")
    with TestClient(create_app(runtime=runtime)) as test_client:
        test_client.kafka = runtime.kafka
        yield test_client


def publish(client, topic, *events):
    for item in events:
        client.kafka.append(topic, item.partition_key.encode(), item.to_bytes())


def records(client, headers=ACME):
    return client.get("/audit", headers=headers).json()


def wait_for(predicate, timeout=3):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met in time")


def test_explicit_audit_redacts_secrets_and_keeps_the_schema(client):
    publish(
        client,
        AUDIT_EVENTS,
        envelope(
            EventType.AUDIT_RECORDED,
            "a1",
            action="user.login",
            actor_id="cust-acme-dana",
            actor_role="customer",
            actor_type="customer",
            resource="cust-acme-dana",
            resource_type="customer",
            resource_id="cust-acme-dana",
            details={"password": "s3cret", "token": "abc", "note": "ok"},
            metadata={"api_key": "hidden"},
        ),
    )
    wait_for(lambda: records(client))
    row = records(client)[0]
    assert row["event_id"] == "a1"
    assert row["tenant_id"] == "acme"
    assert row["actor_id"] == "cust-acme-dana"
    assert row["actor_type"] == "customer"
    assert row["action"] == "user.login"
    assert row["resource_type"] == "customer"
    assert row["resource_id"] == "cust-acme-dana"
    assert row["correlation_id"] == "corr-audit"
    assert row["timestamp"]
    assert row["details"]["password"] == "[redacted]"
    assert row["details"]["token"] == "[redacted]"
    assert row["details"]["note"] == "ok"
    assert row["metadata"]["api_key"] == "[redacted]"
    assert "s3cret" not in str(row)


def test_commerce_and_handoff_actions_are_recorded_once(client):
    publish(
        client,
        COMMERCE_EVENTS,
        envelope(EventType.RETURN_REQUESTED, "r1", order_id="ORD-1001"),
        envelope(EventType.RETURN_REQUESTED, "r1", order_id="ORD-1001"),
        envelope(EventType.REFUND_CREATED, "f1", refund_id="RFD-1", order_id="ORD-1001"),
        envelope(EventType.RETURN_REQUESTED, "g1", topic_tenant="globex", order_id="ORD-2001"),
    )
    publish(
        client,
        ESCALATIONS,
        envelope(
            EventType.HANDOFF_REQUESTED,
            "h1",
            reason="customer_request",
            summary="customer said something private",
        ),
    )
    publish(client, SESSION_EVENTS, envelope(EventType.SESSION_MIGRATED, "s1"))
    wait_for(lambda: len(records(client)) >= 4 and len(records(client, GLOBEX)) == 1)
    actions = {row["action"] for row in records(client)}
    assert "return.requested" in actions
    assert "refund.requested" in actions
    assert "handoff_requested" in actions
    assert "session_migrated" in actions
    handoff = next(row for row in records(client) if row["action"] == "handoff_requested")
    assert "summary" not in handoff["details"]
    assert "summary" not in handoff["metadata"]
    assert handoff["metadata"]["normalized_action"] == "conversation.escalated"
    migrated = next(row for row in records(client) if row["action"] == "session_migrated")
    assert migrated["metadata"]["normalized_action"] == "session.handover"
    assert records(client, GLOBEX)[0]["tenant_id"] == "globex"
    assert sum(1 for row in records(client) if row["event_id"] == "r1") == 1
