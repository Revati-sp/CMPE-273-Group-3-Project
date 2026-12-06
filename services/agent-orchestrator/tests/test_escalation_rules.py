from app.escalation_rules import escalation_reason
from app.routing import decide
from engagehub_common.llm import Classification, RuleBasedProvider
from engagehub_common.topics import AGENT_TYPES


def classify(**overrides):
    values = {"intent": "order", "confidence": 0.9, "sentiment": 0.0}
    values.update(overrides)
    return Classification(**values)


def test_explicit_human_sensitive_frustration_and_uncertainty():
    assert escalation_reason(classify(wants_human=True), tier="standard", negative_count=0, uncertain_count=0) == (
        "customer_request"
    )
    assert (
        escalation_reason(classify(sensitive_topic="legal"), tier="standard", negative_count=0, uncertain_count=0)
        == "sensitive_topic:legal"
    )
    assert (
        escalation_reason(classify(sentiment=-0.9), tier="standard", negative_count=2, uncertain_count=0)
        == "repeated_frustration"
    )
    assert (
        escalation_reason(classify(intent="unknown"), tier="standard", negative_count=0, uncertain_count=2)
        == "uncertainty"
    )


def test_backend_failure_repeated_failure_and_supervisor_decision():
    plain = classify()
    base = {"tier": "standard", "negative_count": 0, "uncertain_count": 0}
    assert escalation_reason(plain, dependency_unavailable=True, **base) == "dependency_unavailable"
    assert escalation_reason(plain, failure_count=3, **base) == "repeated_failure"
    assert escalation_reason(plain, supervisor_requested=True, **base) == "supervisor_decision"


def test_rules_route_those_reasons_to_a_human():
    live = dict.fromkeys(AGENT_TYPES, 1)
    decision = decide(
        classify(),
        tier="standard",
        negative_count=0,
        uncertain_count=0,
        live_workers=live,
        failure_count=3,
    )
    assert decision.escalate and decision.reason == "repeated_failure"


async def test_sentiment_and_frustration_are_rule_based():
    furious = await RuleBasedProvider().classify("I am furious, this is useless!!!")
    calm = await RuleBasedProvider().classify("Where is my order?")
    assert furious.sentiment <= -0.5
    assert calm.sentiment > -0.5
    assert (await RuleBasedProvider().classify("I want a human.")).wants_human
