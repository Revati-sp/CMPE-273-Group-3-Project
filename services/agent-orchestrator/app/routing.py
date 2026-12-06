"""Routing policy: a pure function, so every rule is directly testable."""

from __future__ import annotations

from dataclasses import dataclass

from engagehub_common.llm import INTENT_TO_AGENT, Classification

from app.escalation_rules import (
    FRUSTRATED,
    MAX_NEGATIVE_MESSAGES,
    escalation_reason,
)


@dataclass(frozen=True)
class RoutingDecision:
    escalate: bool
    agent: str
    reason: str
    priority: int


def compute_priority(tier: str, sentiment: float, negative_count: int, sensitive: bool) -> int:
    """Higher runs first in the human queue."""
    priority = 1
    if tier == "vip":
        priority += 2
    if sentiment <= FRUSTRATED or negative_count >= MAX_NEGATIVE_MESSAGES:
        priority += 1
    if sensitive:
        priority += 1
    return priority


def decide(
    classification: Classification,
    *,
    tier: str,
    negative_count: int,
    uncertain_count: int,
    live_workers: dict[str, int],
    failure_count: int = 0,
    dependency_unavailable: bool = False,
    supervisor_requested: bool = False,
) -> RoutingDecision:
    c = classification
    priority = compute_priority(tier, c.sentiment, negative_count, c.sensitive_topic is not None)

    def escalate(reason: str) -> RoutingDecision:
        return RoutingDecision(True, "supervisor", reason, priority)

    reason = escalation_reason(
        c,
        tier=tier,
        negative_count=negative_count,
        uncertain_count=uncertain_count,
        failure_count=failure_count,
        dependency_unavailable=dependency_unavailable,
        supervisor_requested=supervisor_requested,
    )
    if reason:
        return escalate(reason)

    # One angry message goes to the complaint specialist first.
    intent = "complaint" if c.sentiment <= FRUSTRATED else c.intent
    agent = INTENT_TO_AGENT[intent]
    if live_workers.get(agent, 0) == 0:
        # The specialist is down. The Supervisor is the fallback agent when it is up.
        # A human escalation is the last resort, so the message is still owned by someone.
        if agent != "supervisor" and live_workers.get("supervisor", 0) > 0:
            return RoutingDecision(False, "supervisor", f"fallback:{agent}", priority)
        return escalate(f"agent_unavailable:{agent}")
    return RoutingDecision(False, agent, f"intent:{intent}", priority)
