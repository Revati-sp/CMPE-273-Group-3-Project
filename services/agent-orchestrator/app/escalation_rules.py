"""When a conversation leaves the virtual agents for a human.

These checks are rules over the classifier output. Sentiment and the summary are
produced by ``RuleBasedProvider``. No generative model is called.
"""

from __future__ import annotations

from engagehub_common.llm import Classification

FRUSTRATED = -0.5
MAX_NEGATIVE_MESSAGES = 2
MAX_UNCERTAIN_MESSAGES = 2
MAX_FAILED_ATTEMPTS = 3


def escalation_reason(
    classification: Classification,
    *,
    tier: str,
    negative_count: int,
    uncertain_count: int,
    failure_count: int = 0,
    dependency_unavailable: bool = False,
    supervisor_requested: bool = False,
) -> str | None:
    """A reason string when a human should take the conversation, otherwise None."""
    if classification.wants_human:
        return "customer_request"
    if classification.sensitive_topic:
        return f"sensitive_topic:{classification.sensitive_topic}"
    if classification.unsupported:
        return "unsupported_request"
    if dependency_unavailable:
        return "dependency_unavailable"
    if failure_count >= MAX_FAILED_ATTEMPTS:
        return "repeated_failure"
    if supervisor_requested:
        return "supervisor_decision"
    if classification.sentiment <= FRUSTRATED and tier == "vip":
        return "vip_frustrated"
    if negative_count >= MAX_NEGATIVE_MESSAGES:
        return "repeated_frustration"
    if classification.intent == "unknown" and uncertain_count >= MAX_UNCERTAIN_MESSAGES:
        return "uncertainty"
    return None
