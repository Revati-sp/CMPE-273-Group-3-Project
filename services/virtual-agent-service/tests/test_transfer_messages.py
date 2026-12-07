"""The customer is told when a virtual agent hands the conversation to a person, and the
supervisor console's per-agent statistics are recorded."""

import pytest
from app.agents import AGENT_CLASSES, AgentTask
from app.worker import TRANSFER_TEXT, transfer_message
from engagehub_common.agent_stats import AgentStats
from engagehub_common.events import EventType
from engagehub_common.topics import AGENT_EVENTS, CHAT_MESSAGES, ESCALATIONS

pytest_plugins = ("tests.test_agents",)

from tests.test_agents import RECORD, escalation, task_event  # noqa: E402


def test_the_required_sentence():
    assert TRANSFER_TEXT == "I’m transferring your conversation to a human support agent."


@pytest.mark.parametrize(
    ("reason", "lead"),
    [
        ("unsupported_request", "outside what our virtual assistants can help with"),
        ("uncertainty", "able to understand"),
        ("supervisor_decision", "supervisor"),
        ("customer_request", "Of course."),
        ("sensitive_topic:legal", "attention"),
    ],
)
def test_every_transfer_message_contains_the_required_sentence(reason, lead):
    text = transfer_message(reason)
    assert lead in text
    assert text.endswith(TRANSFER_TEXT)


def handoffs(worker_for):
    return [e for e in worker_for.kafka.events(ESCALATIONS) if e.event_type == EventType.HANDOFF_REQUESTED]


async def test_an_unsupported_question_is_transferred_with_its_reason(worker_for):
    await worker_for("supervisor").handle_escalation(
        escalation(reason="unsupported_request", agent="supervisor", text="What is the weather today?"), RECORD
    )
    [message] = [e for e in worker_for.kafka.events(CHAT_MESSAGES) if e.event_type == EventType.SYSTEM_MESSAGE]
    assert TRANSFER_TEXT in message.payload["text"]
    [handoff] = handoffs(worker_for)
    assert handoff.payload["reason"] == "unsupported_request"
    assert handoff.payload["handoff"]["original_request"] == "What is the weather today?"
    assert (await worker_for.store.get("acme", "c1")).workflow_state == "waiting_human"


async def test_a_redelivered_escalation_does_not_queue_twice(worker_for):
    worker = worker_for("supervisor")
    await worker.handle_escalation(escalation(reason="unsupported_request"), RECORD)
    await worker.handle_escalation(escalation(reason="unsupported_request"), RECORD)
    assert len(handoffs(worker_for)) == 1


async def test_a_supervisor_transfer_reaches_the_queue_with_its_reason(worker_for):
    await worker_for("supervisor").handle_escalation(
        escalation(reason="supervisor_decision", agent="supervisor"), RECORD
    )
    assert TRANSFER_TEXT in worker_for.kafka.events(CHAT_MESSAGES)[0].payload["text"]
    assert handoffs(worker_for)[0].payload["reason"] == "supervisor_decision"


async def test_the_first_unclear_message_warns_before_transferring():
    reply = await AGENT_CLASSES["supervisor"](None).respond(
        AgentTask(tenant_id="acme", customer_id="u1", text="blorp", source_message_id="m1")
    )
    assert "didn't quite understand" in reply.text
    assert "transfer you to a human agent" in reply.text


async def test_the_faq_agent_answers_the_faq_question():
    reply = await AGENT_CLASSES["faq"](None).respond(
        AgentTask(tenant_id="acme", customer_id="u1", text="What are your FAQs?", source_message_id="m1")
    )
    assert "frequently asked" in reply.text


async def test_replies_and_escalations_are_counted_per_tenant(worker_for):
    await worker_for("order_tracking").handle_task(task_event(), RECORD)
    await worker_for("supervisor").handle_escalation(escalation(agent="order_tracking"), RECORD)
    stats = AgentStats(worker_for.store.redis)
    snapshot = await stats.snapshot("acme", ["order_tracking", "billing"])
    assert snapshot["order_tracking"]["completed"] == 1
    assert snapshot["order_tracking"]["escalations"] == 1
    assert snapshot["order_tracking"]["average_response_ms"] is not None
    assert snapshot["order_tracking"]["in_flight"] == 0
    assert snapshot["billing"]["completed"] == 0
    assert (await stats.snapshot("globex", ["order_tracking"]))["order_tracking"]["completed"] == 0


async def test_each_reply_publishes_the_named_response_event(worker_for):
    await worker_for("order_tracking").handle_task(task_event(), RECORD)
    await worker_for("order_tracking").handle_task(task_event(), RECORD)  # redelivered
    events = [
        e for e in worker_for.kafka.events(AGENT_EVENTS) if e.event_type == EventType.VIRTUAL_AGENT_RESPONSE_CREATED
    ]
    assert {e.event_id for e in events} == {events[0].event_id}  # same ID: consumers drop the repeat
    assert events[0].payload["agent"] == "order_tracking" and events[0].payload["idempotency_key"]
    assert events[0].correlation_id == "corr-9"
