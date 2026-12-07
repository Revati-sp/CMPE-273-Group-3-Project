"""Human support from another system: forward each handoff to a company's own helpdesk.

HUMAN_HANDOFF_PROVIDER:

- ``builtin`` (default): EngageHub's own queue only; nothing is forwarded.
- ``webhook``: also POST every handoff, signed, to HUMAN_HANDOFF_WEBHOOK_URL
  (engagehub_common/webhooks.py). The EngageHub queue still holds the conversation, so its
  agents and supervisors see it too; the receiver uses the event ID to drop repeats.
- ``package.module:Name``: a class called with ``settings=`` implementing HandoffForwarder.

A forwarding failure raises, so the Kafka consumer retries the handoff (and, after its retries,
dead-letters it). The queue entry is stored once whatever happens: the insert is idempotent.
"""

from __future__ import annotations

from typing import Protocol

import httpx
from engagehub_common.events import EventEnvelope
from engagehub_common.plugins import build, is_object_path
from engagehub_common.webhooks import post_signed


class HandoffForwarder(Protocol):
    async def forward(self, event: EventEnvelope, handoff: dict) -> None: ...


class NoForwarding:
    async def forward(self, event: EventEnvelope, handoff: dict) -> None:
        return None


class WebhookHandoffForwarder:
    def __init__(self, settings, http: httpx.AsyncClient | None = None) -> None:
        if not settings.human_handoff_webhook_url:
            raise ValueError("HUMAN_HANDOFF_PROVIDER=webhook needs HUMAN_HANDOFF_WEBHOOK_URL")
        self.url = settings.human_handoff_webhook_url
        self.secret = settings.human_handoff_webhook_secret
        self.http = http or httpx.AsyncClient(timeout=5.0)

    async def forward(self, event: EventEnvelope, handoff: dict) -> None:
        payload = {
            "event_id": event.event_id,
            "event_type": "conversation.escalated",
            "tenant_id": event.tenant_id,
            "conversation_id": event.conversation_id,
            "customer_id": event.customer_id,
            "correlation_id": event.correlation_id,
            "idempotency_key": f"handoff:{event.event_id}",
            "reason": event.payload.get("reason", ""),
            "priority": event.payload.get("priority"),
            "summary": event.payload.get("summary", ""),
            "handoff": handoff,
        }
        await post_signed(self.http, self.url, self.secret, event.event_id, payload)


def build_forwarder(settings) -> HandoffForwarder:
    name = getattr(settings, "human_handoff_provider", "builtin") or "builtin"
    if name == "builtin":
        return NoForwarding()
    if name == "webhook":
        return WebhookHandoffForwarder(settings)
    if is_object_path(name):
        return build(name, settings=settings)
    raise ValueError(f"unknown HUMAN_HANDOFF_PROVIDER: {name}")
