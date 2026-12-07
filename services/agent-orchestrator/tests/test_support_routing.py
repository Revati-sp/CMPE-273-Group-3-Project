"""The customer site's quick questions, unsupported requests, and the supervisor's agent status."""

import pytest
from app.main import create_app
from engagehub_common.agent_stats import AgentStats
from engagehub_common.events import EventType
from engagehub_common.llm import RuleBasedProvider
from engagehub_common.session.store import SessionStore
from engagehub_common.testing import auth_headers, memory_runtime
from engagehub_common.topics import AGENT_EVENTS, AGENT_TYPES, ESCALATIONS, agent_task_topic
from fastapi.testclient import TestClient

pytest_plugins = ("tests.test_routing",)

from tests.test_routing import RECORD, message  # noqa: E402

QUICK_QUESTIONS = [
    ("Where is my order?", "order_tracking"),
    ("Can I return my product?", "returns_refunds"),
    ("What is the price of this product?", "product_advisor"),
    ("Why was I charged twice?", "billing"),
    ("My product is not working.", "technical_support"),
    ("What are your FAQs?", "faq"),
    ("I want to file a complaint.", "complaint_management"),
]


@pytest.mark.parametrize(("text", "agent"), QUICK_QUESTIONS)
async def test_each_supported_quick_question_reaches_its_virtual_agent(setup, text, agent):
    orchestrator, kafka, _, _ = setup
    await orchestrator.handle_event(message(text), RECORD)
    assert len(kafka.events(agent_task_topic(agent))) == 1
    assert kafka.events(ESCALATIONS) == []
    [selected] = [e for e in kafka.events(AGENT_EVENTS) if e.event_type == EventType.VIRTUAL_AGENT_SELECTED]
    assert selected.payload["agent"] == agent
    assert selected.payload["idempotency_key"] and selected.correlation_id == "corr-1"


async def test_an_unsupported_question_is_escalated_on_the_first_message(setup):
    orchestrator, kafka, _, _ = setup
    assert (await RuleBasedProvider().classify("What is the weather today?")).unsupported
    await orchestrator.handle_event(message("What is the weather today?"), RECORD)
    [escalation] = kafka.events(ESCALATIONS)
    assert escalation.event_type == EventType.ESCALATION_REQUESTED
    assert escalation.payload["reason"] == "unsupported_request"
    assert escalation.payload["text"] == "What is the weather today?"
    for agent in AGENT_TYPES:
        assert kafka.events(agent_task_topic(agent)) == []


async def test_an_unclear_message_gets_a_clarifying_question_first(setup):
    orchestrator, kafka, _, _ = setup
    await orchestrator.handle_event(message("zzzz qqqq"), RECORD)
    assert kafka.events(ESCALATIONS) == []
    assert len(kafka.events(agent_task_topic("supervisor"))) == 1


async def test_a_supported_word_wins_over_an_off_topic_one():
    classification = await RuleBasedProvider().classify("Will the rain delay my order delivery?")
    assert classification.intent == "order" and not classification.unsupported


@pytest.fixture
def client():
    runtime = memory_runtime("agent-orchestrator")
    with TestClient(create_app(runtime=runtime)) as test_client:
        test_client.store = SessionStore(runtime.redis)
        yield test_client


SUPERVISOR = auth_headers(subject="admin-acme-supervisor", role="admin")


def test_status_lists_all_eight_virtual_agents_with_real_counters(client):
    client.portal.call(client.store.worker_heartbeat, "order_tracking", "w1")
    client.portal.call(client.store.worker_heartbeat, "order_tracking", "w2")
    stats = AgentStats(client.store.redis)
    client.portal.call(stats.task_started, "order_tracking")
    client.portal.call(lambda: stats.task_finished("acme", "order_tracking", "c1", ok=True, response_ms=120))
    client.portal.call(stats.escalated, "acme", "order_tracking", "c2")
    body = client.get("/agents/status", headers=SUPERVISOR).json()
    agents = {a["agent_type"]: a for a in body["agents"]}
    assert list(agents) == list(AGENT_TYPES) and len(agents) == 8
    tracking = agents["order_tracking"]
    assert tracking["name"] == "Order Tracking" and tracking["kafka_topic"] == "chat.agent-tasks.order_tracking"
    assert tracking["live_workers"] == 2 and tracking["online"] and tracking["health"] == "healthy"
    assert tracking["completed"] == 1 and tracking["escalations"] == 1 and tracking["active_conversations"] == 1
    assert tracking["average_response_ms"] == 120 and tracking["last_heartbeat"]
    assert agents["billing"]["online"] is False and agents["billing"]["health"] == "offline"


def test_status_is_tenant_scoped_and_for_supervisors(client):
    stats = AgentStats(client.store.redis)
    client.portal.call(lambda: stats.task_finished("acme", "billing", "c1", ok=True, response_ms=50))
    globex = auth_headers(subject="admin-globex", role="admin", tenant="globex")
    billing = {a["agent_type"]: a for a in client.get("/agents/status", headers=globex).json()["agents"]}["billing"]
    assert billing["completed"] == 0
    assert (
        client.get("/agents/status", headers=auth_headers(subject="agent-acme-alice", role="agent")).status_code == 403
    )
