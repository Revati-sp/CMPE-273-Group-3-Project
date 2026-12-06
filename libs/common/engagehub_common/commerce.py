"""Shared envelope for product, return, and refund events.

The payload always carries an idempotency key. The event id is derived from that
key and the event type, so a redelivered command publishes the same record.
"""

from __future__ import annotations

from typing import Any

from engagehub_common.events import EventEnvelope, EventType, derive_event_id

PRODUCT_EVENTS = frozenset(
    {
        EventType.PRODUCT_CREATED,
        EventType.PRODUCT_UPDATED,
        EventType.PRODUCT_INVENTORY_UPDATED,
    }
)
ORDER_EVENTS = frozenset(
    {
        EventType.RETURN_REQUESTED,
        EventType.RETURN_APPROVED,
        EventType.RETURN_REJECTED,
        EventType.RETURN_ITEM_RECEIVED,
        EventType.RETURN_CANCELLED,
        EventType.REFUND_CREATED,
        EventType.REFUND_COMPLETED,
    }
)


def commerce_event(
    *,
    event_type: EventType,
    tenant_id: str,
    correlation_id: str,
    producer_service: str,
    idempotency_key: str,
    customer_id: str | None = None,
    payload: dict[str, Any] | None = None,
) -> EventEnvelope:
    body = {**(payload or {}), "idempotency_key": idempotency_key}
    return EventEnvelope(
        event_id=derive_event_id(idempotency_key, event_type.value),
        event_type=event_type,
        tenant_id=tenant_id,
        customer_id=customer_id,
        correlation_id=correlation_id,
        producer_service=producer_service,
        payload=body,
    )
