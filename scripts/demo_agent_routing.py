#!/usr/bin/env python3
"""Show how example questions are classified, routed, and answered.

This runs in-process. It does not publish to a broker and it does not call the
domain services. The selected topic is the one the orchestrator would use.

    python scripts/demo_agent_routing.py
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "libs" / "common"))

import importlib  # noqa: E402

from engagehub_common.llm import RuleBasedProvider  # noqa: E402
from engagehub_common.topics import AGENT_TYPES, ESCALATIONS, agent_task_topic  # noqa: E402


def _load(service: str, module: str):
    """The orchestrator and the virtual agents both use the package name ``app``."""
    for name in list(sys.modules):
        if name == "app" or name.startswith("app."):
            del sys.modules[name]
    root = str(ROOT / "services" / service)
    while root in sys.path:
        sys.path.remove(root)
    sys.path.insert(0, root)
    return importlib.import_module(f"app.{module}")


EXAMPLES = (
    "Where is my order?",
    "Can I return this?",
    "Why was I charged twice?",
    "My device is broken.",
    "I want a human.",
    "What are your hours?",
    "zzzz qqqq",
)

ORDER = {
    "id": "ORD-1001",
    "status": "delivered",
    "total": 120.0,
    "payment_status": "paid",
    "tracking_number": "TRK1",
    "estimated_delivery": "2026-01-01",
}
PRODUCT = {"id": "p1", "name": "Trail Tent", "price": 150.0, "description": "A tent", "stock": 3}


class Catalog:
    async def search_products(self, tenant_id, customer_id, *, query="", max_price=None):
        return [PRODUCT] if query == "tent" else []

    async def recommendations(self, tenant_id, customer_id, *, max_price=None):
        return [PRODUCT]

    async def get_order(self, tenant_id, customer_id, order_id):
        return ORDER if tenant_id == "acme" and order_id == ORDER["id"] else None

    async def list_orders(self, tenant_id, customer_id):
        return [ORDER] if tenant_id == "acme" else []

    async def create_return(self, tenant_id, customer_id, order_id, reason, key):
        return {"id": "RET-1", "order_id": order_id}


def _handlers():
    decide = _load("agent-orchestrator", "routing").decide
    agents = _load("virtual-agent-service", "agents")
    return decide, agents.AGENT_CLASSES, agents.AgentTask


async def preview(text: str) -> dict[str, str]:
    decide, agents, task = _handlers()
    classification = await RuleBasedProvider().classify(text)
    decision = decide(
        classification,
        tier="standard",
        negative_count=1 if classification.sentiment <= -0.5 else 0,
        uncertain_count=1 if classification.intent == "unknown" else 0,
        live_workers=dict.fromkeys(AGENT_TYPES, 1),
    )
    topic = ESCALATIONS if decision.escalate else agent_task_topic(decision.agent)
    if decision.escalate:
        result = f"escalated ({decision.reason}); the supervisor hands this to the human queue"
    else:
        reply = await agents[decision.agent](Catalog()).respond(task("acme", "u1", text, "demo"))
        result = f"escalated ({reply.escalate_reason})" if reply.escalate_reason else reply.text.replace("\n", " ")
    return {
        "question": text,
        "intent": classification.intent,
        "agent": decision.agent,
        "topic": topic,
        "result": result,
    }


async def main() -> None:
    for text in EXAMPLES:
        row = await preview(text)
        print(f"question: {row['question']}")
        print(f"intent: {row['intent']}")
        print(f"agent: {row['agent']}")
        print(f"topic: {row['topic']}")
        print(f"result: {row['result']}")
        print()


if __name__ == "__main__":
    asyncio.run(main())
