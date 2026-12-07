from pathlib import Path

import fakeredis.aioredis
import pytest
from app.orchestrator import Orchestrator
from app.routing import compute_priority, decide
from engagehub_common.config import ServiceSettings
from engagehub_common.events import EventEnvelope, EventType, sender
from engagehub_common.llm import Classification, RuleBasedProvider
from engagehub_common.messaging.bus import Record
from engagehub_common.messaging.memory import InMemoryKafka
from engagehub_common.session.store import SessionState, SessionStore
from engagehub_common.topics import AGENT_EVENTS, AGENT_TYPES, ANALYTICS, ESCALATIONS, agent_task_topic

ALL_LIVE = dict.fromkeys(AGENT_TYPES, 1)
DEMO_PHRASES = (Path(__file__).resolve().parents[3] / "demo" / "phrases.txt").read_text().splitlines()


def classify(**overrides):
    return Classification(**{"intent": "product", "confidence": 0.9, "sentiment": 0.0, **overrides})


def route(c, tier="standard", negative=0, uncertain=0, live=None):
    return decide(c, tier=tier, negative_count=negative, uncertain_count=uncertain, live_workers=live or ALL_LIVE)


@pytest.mark.parametrize(
    "intent,agent",
    [
        ("product", "product_advisor"),
        ("order", "order_tracking"),
        ("returns", "returns_refunds"),
        ("billing", "billing"),
        ("technical", "technical_support"),
        ("faq", "faq"),
        ("complaint", "complaint_management"),
        ("unknown", "supervisor"),
    ],
)
def test_intent_routes_to_the_specialist(intent, agent):
    decision = route(classify(intent=intent))
    assert not decision.escalate and decision.agent == agent


def test_explicit_human_request_escalates():
    decision = route(classify(wants_human=True))
    assert decision.escalate and decision.reason == "customer_request"


def test_sensitive_topic_escalates_with_higher_priority():
    decision = route(classify(sensitive_topic="legal"))
    assert decision.escalate and decision.reason == "sensitive_topic:legal" and decision.priority == 2


def test_first_angry_message_goes_to_complaints_and_second_escalates():
    first = route(classify(sentiment=-0.8), negative=1)
    assert not first.escalate and first.agent == "complaint_management"
    assert route(classify(sentiment=-0.8), negative=2).reason == "repeated_frustration"


def test_frustrated_vip_escalates_immediately_with_top_priority():
    decision = route(classify(sentiment=-0.8), tier="vip", negative=1)
    assert decision.escalate and decision.reason == "vip_frustrated" and decision.priority == 4


def test_repeated_uncertainty_escalates():
    assert route(classify(intent="unknown"), uncertain=1).agent == "supervisor"
    assert route(classify(intent="unknown"), uncertain=2).reason == "uncertainty"


def test_unavailable_specialist_falls_back_to_the_supervisor():
    decision = route(classify(), live={**ALL_LIVE, "product_advisor": 0})
    assert not decision.escalate and decision.agent == "supervisor"
    assert decision.reason == "fallback:product_advisor"


def test_unavailable_specialist_escalates_when_the_supervisor_is_also_down():
    decision = route(classify(), live={**ALL_LIVE, "product_advisor": 0, "supervisor": 0})
    assert decision.escalate and decision.reason == "agent_unavailable:product_advisor"


def test_priority_combines_signals():
    assert compute_priority("standard", 0, 0, False) == 1
    assert compute_priority("vip", -0.9, 2, True) == 5


class FixedTier:
    def __init__(self, tier="standard"):
        self.tier_value, self.calls = tier, 0

    async def tier(self, tenant, customer):
        self.calls += 1
        return self.tier_value


@pytest.fixture
async def setup():
    kafka = InMemoryKafka()
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    store = SessionStore(redis)
    await store.create(SessionState(conversation_id="c1", session_id="s", tenant_id="acme", customer_id="u1"))
    for agent in AGENT_TYPES:
        await store.worker_heartbeat(agent, "w1")
    settings = ServiceSettings(service_name="agent-orchestrator", otel_enabled=False)
    tiers = FixedTier()
    orchestrator = Orchestrator(settings, store, kafka.producer(), RuleBasedProvider(), tiers)
    yield orchestrator, kafka, store, tiers
    await redis.aclose()


def message(text, event_id="e1", seq=1):
    return EventEnvelope(
        event_id=event_id,
        event_type=EventType.CUSTOMER_MESSAGE,
        conversation_id="c1",
        tenant_id="acme",
        customer_id="u1",
        message_id=f"m{seq}",
        sequence_number=seq,
        producer_service="chat-service",
        correlation_id="corr-1",
        payload={"text": text, "sender": sender("customer", "u1", "D")},
    )


RECORD = Record("chat.messages", 0, 0, b"c1", b"")


async def test_message_becomes_task_for_the_right_agent(setup):
    orchestrator, kafka, _, _ = setup
    await orchestrator.handle_event(message("where is my order ORD-1001?"), RECORD)
    tasks = kafka.events(agent_task_topic("order_tracking"))
    assert len(tasks) == 1
    assert tasks[0].correlation_id == "corr-1" and tasks[0].payload["source_message_id"] == "m1"
    assert len(kafka.events(ANALYTICS)) == 1
    agent_events = [e.event_type for e in kafka.events(AGENT_EVENTS)]
    assert agent_events == [EventType.AGENT_ROUTED, EventType.VIRTUAL_AGENT_SELECTED]


async def test_replayed_input_produces_identical_event_ids(setup):
    orchestrator, kafka, _, _ = setup
    await orchestrator.handle_event(message("recommend a tent"), RECORD)
    await orchestrator.handle_event(message("recommend a tent"), RECORD)
    tasks = kafka.events(agent_task_topic("product_advisor"))
    assert tasks[0].event_id == tasks[1].event_id


async def test_human_request_publishes_escalation(setup):
    orchestrator, kafka, _, _ = setup
    await orchestrator.handle_event(message("I want to talk to a real person"), RECORD)
    escalations = kafka.events(ESCALATIONS)
    assert escalations[0].event_type == EventType.ESCALATION_REQUESTED
    assert escalations[0].payload["reason"] == "customer_request"
    assert escalations[0].payload["summary"]


async def test_unacceptable_get_me_a_manager_escalates_with_summary(setup):
    orchestrator, kafka, _, _ = setup
    await orchestrator.handle_event(message(DEMO_PHRASES[2]), RECORD)
    escalations = kafka.events(ESCALATIONS)
    assert len(escalations) == 1
    payload = escalations[0].payload
    assert escalations[0].event_type == EventType.ESCALATION_REQUESTED
    assert payload["reason"] == "customer_request"
    assert "unacceptable" in payload["summary"].lower()
    assert kafka.events(agent_task_topic("complaint_management")) == []


@pytest.mark.parametrize("workflow", ["human_active", "waiting_human", "resolved"])
async def test_conversations_not_owned_by_virtual_agents_are_left_alone(setup, workflow):
    orchestrator, kafka, store, _ = setup
    await store.update("acme", "c1", workflow_state=workflow)
    await orchestrator.handle_event(message("where is my order?"), RECORD)
    assert kafka.events(AGENT_EVENTS) == []


async def test_non_customer_messages_are_ignored(setup):
    orchestrator, kafka, _, _ = setup
    reply = message("hello").model_copy(update={"event_type": EventType.AGENT_MESSAGE})
    await orchestrator.handle_event(reply, RECORD)
    assert kafka.events(AGENT_EVENTS) == []


@pytest.mark.parametrize(
    "text,intent,agent",
    [
        ("Where is my order?", "order", "order_tracking"),
        ("Can I return this?", "returns", "returns_refunds"),
        ("Why was I charged twice?", "billing", "billing"),
        ("My device is broken.", "technical", "technical_support"),
        ("What are your hours?", "faq", "faq"),
        ("zzzz qqqq", "unknown", "supervisor"),
    ],
)
async def test_example_question_is_published_to_that_agents_topic(setup, text, intent, agent):
    orchestrator, kafka, _, _ = setup
    assert (await RuleBasedProvider().classify(text)).intent == intent
    await orchestrator.handle_event(message(text), RECORD)
    topic = agent_task_topic(agent)
    task = kafka.events(topic)[0]
    assert kafka.records(topic)[0].key == b"c1"
    assert task.tenant_id == "acme" and task.conversation_id == "c1"
    assert task.message_id == "m1" and task.correlation_id == "corr-1"
    assert task.payload["intent"] == intent and task.event_id


async def test_human_request_is_an_escalation_not_a_specialist_task(setup):
    orchestrator, kafka, _, _ = setup
    classification = await RuleBasedProvider().classify("I want a human.")
    assert classification.wants_human
    await orchestrator.handle_event(message("I want a human."), RECORD)
    escalation = kafka.events(ESCALATIONS)[0]
    assert escalation.event_type == EventType.ESCALATION_REQUESTED
    assert escalation.payload["reason"] == "customer_request" and escalation.payload["agent"] == "supervisor"
    assert kafka.records(ESCALATIONS)[0].key == b"c1"
    for agent in AGENT_TYPES:
        assert kafka.events(agent_task_topic(agent)) == []


async def test_routing_keeps_each_tenants_conversation_on_its_own_key(setup):
    orchestrator, kafka, store, _ = setup
    await store.create(SessionState(conversation_id="c2", session_id="s2", tenant_id="globex", customer_id="g1"))
    await orchestrator.handle_event(message("where is my order?", "e-acme"), RECORD)
    globex = message("where is my order?", "e-globex", 1).model_copy(
        update={"tenant_id": "globex", "conversation_id": "c2", "customer_id": "g1", "message_id": "m-globex"}
    )
    await orchestrator.handle_event(globex, Record("chat.messages", 0, 0, b"c2", b""))
    tasks = kafka.events(agent_task_topic("order_tracking"))
    assert {(task.tenant_id, task.conversation_id, task.message_id) for task in tasks} == {
        ("acme", "c1", "m1"),
        ("globex", "c2", "m-globex"),
    }
    assert {record.key for record in kafka.records(agent_task_topic("order_tracking"))} == {b"c1", b"c2"}


async def test_tier_is_cached_on_the_session(setup):
    orchestrator, _, store, tiers = setup
    await orchestrator.handle_event(message("recommend a tent", "e1", 1), RECORD)
    await orchestrator.handle_event(message("recommend boots", "e2", 2), RECORD)
    assert tiers.calls == 1
    assert (await store.get("acme", "c1")).customer_tier == "standard"
