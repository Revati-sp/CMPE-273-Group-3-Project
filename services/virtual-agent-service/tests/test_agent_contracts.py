from app.agents import AGENT_CLASSES
from app.contracts import CONTRACTS, IDEMPOTENCY, contract_for
from engagehub_common.topics import AGENT_TYPES, agent_task_topic


def test_each_agent_has_a_topic_group_and_intent():
    assert set(CONTRACTS) == set(AGENT_TYPES) == set(AGENT_CLASSES)
    for agent_type, contract in CONTRACTS.items():
        assert contract.agent_type == agent_type
        assert contract.display_name == AGENT_CLASSES[agent_type].display_name
        assert contract.intents
        assert contract.response and contract.fallback and contract.on_error
        assert contract.topic == agent_task_topic(agent_type)
        assert contract.consumer_group == f"va-{agent_type}"
    assert "at-least-once" in IDEMPOTENCY
    assert "exactly-once" not in IDEMPOTENCY


def test_unknown_contract_is_refused():
    try:
        contract_for("nonsense")
    except ValueError as exc:
        assert "nonsense" in str(exc)
    else:
        raise AssertionError("expected ValueError")
