"""Rules-based handoff payload for a human agent.

The summary text comes from ``RuleBasedProvider`` (keyword rules), not from a
generative model. ``summary_method`` is always ``rules``.
"""

from __future__ import annotations

import re

_ORDER = re.compile(r"\bORD-\d+\b", re.I)
_PRODUCT = re.compile(r"\bP-\d+\b", re.I)

_NEXT_ACTION = {
    "customer_request": "Continue from the customer's last question. They asked for a person.",
    "dependency_unavailable": "The virtual agent could not reach a backend service. Check it, then answer.",
    "repeated_failure": "The same issue failed more than once. Do not repeat the failed step.",
    "repeated_frustration": "Acknowledge the frustration before solving the request.",
    "vip_frustrated": "This is a frustrated VIP. Acknowledge it, then solve the request.",
    "uncertainty": "The request was not understood. Ask one clarifying question.",
    "supervisor_decision": "The supervisor asked for a human. Read the summary, then take over.",
    "billing_dispute": "Review the charge before promising a refund.",
    "refund_approval_required": "A refund over the limit needs approval. Confirm the order, then decide.",
    "troubleshooting_exhausted": "The troubleshooting step did not work. Try a different one or replace the item.",
    "queue_timeout": "This conversation waited past the queue limit. Take it next.",
}


def frustration_level(sentiment: float, frustrated: bool) -> str:
    if frustrated or sentiment <= -0.5:
        return "high"
    if sentiment < 0:
        return "medium"
    return "low"


def recommended_next_action(reason: str, intent: str) -> str:
    base = reason.split(":", 1)[0]
    if base in _NEXT_ACTION:
        return _NEXT_ACTION[base]
    if base == "sensitive_topic":
        return "This request is sensitive. Do not guess. Follow the support policy for it."
    return f"Read the summary and continue the {intent or 'unknown'} request."


def build_handoff(
    *,
    tenant_id: str,
    conversation_id: str,
    customer_id: str,
    original_request: str,
    intent: str,
    virtual_agent: str,
    history_summary: str,
    sentiment: float,
    frustrated: bool,
    reason: str,
    actions_attempted: list[str],
    timestamp: str,
    order_id: str | None = None,
    product_id: str | None = None,
) -> dict:
    text = f"{original_request}\n{history_summary}"
    order = order_id or (match.group(0).upper() if (match := _ORDER.search(text)) else None)
    product = product_id or (match.group(0).upper() if (match := _PRODUCT.search(text)) else None)
    return {
        "tenant_id": tenant_id,
        "conversation_id": conversation_id,
        "customer_id": customer_id,
        "original_request": original_request,
        "intent": intent,
        "virtual_agent": virtual_agent,
        "history_summary": history_summary,
        "sentiment": sentiment,
        "frustration_level": frustration_level(sentiment, frustrated),
        "reason": reason,
        "actions_attempted": list(actions_attempted),
        "order_id": order,
        "product_id": product,
        "recommended_next_action": recommended_next_action(reason, intent),
        "timestamp": timestamp,
        "summary_method": "rules",
    }
