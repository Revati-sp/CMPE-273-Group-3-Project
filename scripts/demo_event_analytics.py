"""Publish one order event, an escalation, a retry, and a dead letter.

Notifications are stored by a local adapter. Nothing is emailed or texted.
The same order event is published twice and stored once.

    python scripts/demo_event_analytics.py
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.environ.setdefault("JWT_SECRET", "test-secret-test-secret-test-secret-123")
os.environ.setdefault("OTEL_ENABLED", "false")
sys.path.insert(0, str(ROOT / "libs" / "common"))

from engagehub_common.events import EventEnvelope, EventType  # noqa: E402
from engagehub_common.messaging.memory import InMemoryKafka  # noqa: E402
from engagehub_common.testing import auth_headers, memory_runtime  # noqa: E402
from engagehub_common.topics import COMMERCE_EVENTS, DEAD_LETTER, ESCALATIONS, NOTIFICATIONS  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

DANA = auth_headers(subject="cust-acme-dana")
ADMIN = auth_headers(subject="admin-acme", role="admin")


def load_factory(service: str):
    for name in list(sys.modules):
        if name == "app" or name.startswith("app."):
            del sys.modules[name]
    sys.path.insert(0, str(ROOT / "services" / service))
    from app.main import create_app

    return create_app


def wait_for(predicate, timeout=5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise SystemExit("timed out waiting for consumers")


def publish(kafka, topic, event: EventEnvelope) -> None:
    kafka.append(topic, event.partition_key.encode(), event.to_bytes())


def main() -> None:
    notifications = load_factory("notification-service")
    analytics = load_factory("analytics-service")
    audit = load_factory("audit-service")
    kafka = InMemoryKafka()
    with (
        TestClient(notifications(runtime=memory_runtime("notification-service", kafka=kafka))) as notice,
        TestClient(analytics(runtime=memory_runtime("analytics-service", kafka=kafka))) as metrics,
        TestClient(audit(runtime=memory_runtime("audit-service", kafka=kafka))) as audit_api,
    ):
        order = EventEnvelope(
            event_id="order-1",
            event_type=EventType.RETURN_REQUESTED,
            tenant_id="acme",
            customer_id="cust-acme-dana",
            correlation_id="corr-order",
            producer_service="demo",
            payload={"order_id": "ORD-1001", "idempotency_key": "order-1"},
        )
        publish(kafka, COMMERCE_EVENTS, order)
        publish(kafka, COMMERCE_EVENTS, order)
        wait_for(lambda: len(notice.get("/notifications", headers=DANA).json()) == 1)
        stored = notice.get("/notifications", headers=DANA).json()[0]
        print(f"notification: {stored['kind']} status={stored['status']} event_id={stored['event_id']}")
        print(f"duplicate: stored {len(notice.get('/notifications', headers=DANA).json())} time")

        publish(
            kafka,
            ESCALATIONS,
            EventEnvelope(
                event_id="esc-1",
                event_type=EventType.HANDOFF_REQUESTED,
                conversation_id="c-demo",
                tenant_id="acme",
                customer_id="cust-acme-dana",
                correlation_id="corr-esc",
                producer_service="demo",
                payload={"reason": "customer_request", "summary": "the customer asked for a person"},
            ),
        )
        wait_for(lambda: metrics.get("/analytics/overview", headers=ADMIN).json()["escalations"] == 1)
        overview = metrics.get("/analytics/overview", headers=ADMIN).json()
        print(
            f"analytics: escalations={overview['escalations']} duplicates_prevented={overview['duplicates_prevented']}"
        )
        wait_for(lambda: any(row["event_id"] == "esc-1" for row in audit_api.get("/audit", headers=ADMIN).json()))
        record = next(row for row in audit_api.get("/audit", headers=ADMIN).json() if row["event_id"] == "esc-1")
        print(f"audit: action={record['action']} correlation_id={record['correlation_id']}")
        print(f"audit_normalized: {record['metadata'].get('normalized_action')}")

        notice.app.state.notifier.temporary_failures = 2
        publish(
            kafka,
            NOTIFICATIONS,
            EventEnvelope(
                event_id="retry-1",
                event_type=EventType.NOTIFICATION_REQUESTED,
                conversation_id="c-demo",
                tenant_id="acme",
                customer_id="cust-acme-dana",
                correlation_id="corr-retry",
                producer_service="demo",
                payload={
                    "recipient_id": "cust-acme-dana",
                    "kind": "order_status_changed",
                    "title": "Retry me",
                    "body": "temporary outage",
                },
            ),
        )
        wait_for(
            lambda: any(
                row["id"] == "retry-1" and row["status"] == "sent"
                for row in notice.get("/notifications", headers=DANA).json()
            )
        )
        retried = next(row for row in notice.get("/notifications", headers=DANA).json() if row["id"] == "retry-1")
        print(f"retry: attempts={retried['attempts']} status={retried['status']}")

        publish(
            kafka,
            NOTIFICATIONS,
            EventEnvelope(
                event_id="dead-1",
                event_type=EventType.NOTIFICATION_REQUESTED,
                conversation_id="c-demo",
                tenant_id="acme",
                customer_id="cust-acme-dana",
                correlation_id="corr-dead",
                producer_service="demo",
                payload={
                    "recipient_id": "cust-acme-dana",
                    "kind": "undeliverable",
                    "title": "Cannot deliver",
                    "body": "no route",
                },
            ),
        )
        wait_for(
            lambda: any(
                letter.payload.get("original", {}).get("event_id") == "dead-1" for letter in kafka.events(DEAD_LETTER)
            )
        )
        print(f"dead_letter: {kafka.events(DEAD_LETTER)[-1].payload['reason']}")


if __name__ == "__main__":
    main()
