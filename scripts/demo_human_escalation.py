#!/usr/bin/env python3
"""Walk a conversation from a frustrated customer to a resolved human-agent case.

The classifier and the handoff summary are rules, not a generative model.
Nothing is published to a broker outside this process.

    python scripts/demo_human_escalation.py
"""

from __future__ import annotations

import sys
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "libs" / "common"), str(ROOT / "services" / "agent-orchestrator")]

from app.escalation_rules import escalation_reason  # noqa: E402
from engagehub_common.events import EventEnvelope, EventType  # noqa: E402
from engagehub_common.handoff import build_handoff  # noqa: E402
from engagehub_common.llm import RuleBasedProvider  # noqa: E402
from engagehub_common.session.store import SessionState, SessionStore  # noqa: E402
from engagehub_common.testing import auth_headers, memory_runtime  # noqa: E402
from engagehub_common.topics import ESCALATIONS  # noqa: E402

QUESTION = "This is ridiculous, I want a human. Where is ORD-1001?"


def _load_queue():
    for name in list(sys.modules):
        if name == "app" or name.startswith("app."):
            del sys.modules[name]
    root = str(ROOT / "services" / "human-agent-service")
    while root in sys.path:
        sys.path.remove(root)
    sys.path.insert(0, root)
    import importlib

    return importlib.import_module("app.main").create_app


def main() -> None:
    import asyncio

    classification = asyncio.run(RuleBasedProvider().classify(QUESTION))
    reason = escalation_reason(classification, tier="standard", negative_count=1, uncertain_count=0)
    if reason is None:
        raise SystemExit("the example question was not escalated")
    handoff = build_handoff(
        tenant_id="acme",
        conversation_id="c1",
        customer_id="cust-1",
        original_request=QUESTION,
        intent=classification.intent,
        virtual_agent="supervisor",
        history_summary=f'Customer opened with: "{QUESTION}".',
        sentiment=classification.sentiment,
        frustrated=classification.sentiment <= -0.5 or classification.wants_human,
        reason=reason,
        actions_attempted=["supervisor"],
        timestamp="2026-12-06T21:00:00+00:00",
    )
    create_app = _load_queue()
    runtime = memory_runtime("human-agent-service")
    http = httpx.AsyncClient(transport=httpx.MockTransport(lambda _request: httpx.Response(404)))
    app = create_app(runtime=runtime, history=_History(), http=http)
    alice = auth_headers(subject="agent-acme-alice", role="agent", name="Alice Morgan")
    with TestClient(app) as client:
        SessionStore(runtime.redis)
        client.portal.call(
            SessionStore(runtime.redis).create,
            SessionState(conversation_id="c1", session_id="s", tenant_id="acme", customer_id="cust-1"),
        )
        event = EventEnvelope(
            event_id="handoff-demo",
            event_type=EventType.HANDOFF_REQUESTED,
            conversation_id="c1",
            tenant_id="acme",
            customer_id="cust-1",
            producer_service="virtual-agent-service",
            correlation_id="corr-demo",
            payload={
                "summary": handoff["history_summary"],
                "reason": reason,
                "priority": 2,
                "intent": classification.intent,
                "sentiment": classification.sentiment,
                "frustrated": True,
                "handler": "supervisor",
                "handoff": handoff,
            },
        )
        runtime.kafka.append(ESCALATIONS, b"c1", event.to_bytes())
        assert client.put("/agents/me/status", json={"status": "available"}, headers=alice).status_code == 200

        def offered() -> bool:
            return bool(client.get("/queue", headers=alice).json()["offers"])

        for _ in range(100):
            if offered():
                break
        else:
            raise SystemExit("the conversation was not offered")
        accepted = client.post("/queue/c1/accept", headers=alice)
        note = client.post(
            "/conversations/c1/notes", json={"text": "Checked ORD-1001 with the warehouse."}, headers=alice
        )
        resolved = client.post("/conversations/c1/resolve", headers=alice)
        if accepted.status_code != 200 or note.status_code != 201 or resolved.status_code != 200:
            raise SystemExit(f"workflow failed: {accepted.status_code} {note.status_code} {resolved.status_code}")

    print(f"question: {QUESTION}")
    print(f"intent: {classification.intent}")
    print(f"sentiment: {classification.sentiment}")
    print(f"escalated: {reason}")
    print("handoff:")
    print(f"  tenant_id: {handoff['tenant_id']}")
    print(f"  conversation_id: {handoff['conversation_id']}")
    print(f"  frustration_level: {handoff['frustration_level']}")
    print(f"  order_id: {handoff['order_id']}")
    print(f"  recommended_next_action: {handoff['recommended_next_action']}")
    print("  summary_method: rules")
    print("accepted: agent-acme-alice")
    print("note: Checked ORD-1001 with the warehouse.")
    print("resolved: c1")


class _History:
    async def messages_after(self, *_args, **_kwargs):
        return []

    async def restore_session(self, *_args, **_kwargs):
        return False


if __name__ == "__main__":
    main()
