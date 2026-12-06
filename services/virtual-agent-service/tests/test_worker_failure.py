"""A failed worker must not drop a task, and a repeat delivery must not duplicate the reply."""

import asyncio

import fakeredis.aioredis
from app.agents import AGENT_CLASSES
from app.clients import DependencyUnavailable
from app.worker import AgentWorker
from engagehub_common.events import EventEnvelope, EventType
from engagehub_common.llm import RuleBasedProvider
from engagehub_common.messaging.bus import Record
from engagehub_common.messaging.consumer import ConsumerRunner
from engagehub_common.messaging.memory import InMemoryKafka
from engagehub_common.session.store import SessionState, SessionStore
from engagehub_common.testing import memory_runtime
from engagehub_common.topics import CHAT_MESSAGES, DEAD_LETTER, agent_task_topic
from prometheus_client import REGISTRY

RECORD = Record("t", 0, 0, b"c1", b"")


class FakeDomain:
    def __init__(self):
        self.failing = False

    def _check(self):
        if self.failing:
            raise DependencyUnavailable("down")

    async def search_products(self, *_args, **_kwargs):
        self._check()
        return []

    async def recommendations(self, *_args, **_kwargs):
        self._check()
        return []

    async def get_order(self, *_args, **_kwargs):
        self._check()
        return None

    async def list_orders(self, *_args, **_kwargs):
        self._check()
        return []

    async def create_return(self, *_args, **_kwargs):
        self._check()
        return None


class FakeHistory:
    async def messages_after(self, *_args, **_kwargs):
        return []

    async def restore_session(self, *_args, **_kwargs):
        return False


def task_event(text="where is ORD-1001", event_id="e1"):
    return EventEnvelope(
        event_id=event_id,
        event_type=EventType.AGENT_TASK,
        conversation_id="c1",
        tenant_id="acme",
        customer_id="u1",
        message_id="m1",
        producer_service="agent-orchestrator",
        correlation_id="corr-9",
        payload={"text": text, "source_message_id": "m1", "language": "en", "priority": 1},
    )


def _count(name: str, labels: dict) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0


async def _worker(agent_type, kafka, redis):
    runtime = memory_runtime("virtual-agent-service", kafka=kafka, redis=redis, db=False)
    store = SessionStore(redis)
    worker = AgentWorker(
        AGENT_CLASSES[agent_type](FakeDomain()),
        runtime,
        store,
        runtime.producer,
        FakeHistory(),
        RuleBasedProvider(),
    )
    return worker, store


async def test_a_repeated_delivery_is_counted_and_does_not_duplicate_the_reply():
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    kafka = InMemoryKafka()
    worker, store = await _worker("faq", kafka, redis)
    await store.create(SessionState(conversation_id="c1", session_id="s", tenant_id="acme", customer_id="u1"))
    event = task_event("what's the warranty", event_id="e-retry")
    before = _count("engagehub_agent_tasks_retried_total", {"agent_type": "faq"})
    await worker.handle_task(event, RECORD)
    await worker.handle_task(event, RECORD)
    assert _count("engagehub_agent_tasks_retried_total", {"agent_type": "faq"}) == before + 1
    assert len(kafka.events(CHAT_MESSAGES)) == 1
    await redis.aclose()


async def test_dependency_failure_counts_an_escalation():
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    kafka = InMemoryKafka()
    domain = FakeDomain()
    domain.failing = True
    runtime = memory_runtime("virtual-agent-service", kafka=kafka, redis=redis, db=False)
    store = SessionStore(redis)
    await store.create(SessionState(conversation_id="c1", session_id="s", tenant_id="acme", customer_id="u1"))
    worker = AgentWorker(
        AGENT_CLASSES["order_tracking"](domain), runtime, store, runtime.producer, FakeHistory(), RuleBasedProvider()
    )
    before = _count(
        "engagehub_agent_tasks_escalated_total",
        {"agent_type": "order_tracking", "reason": "dependency_unavailable"},
    )
    await worker.handle_task(task_event(), RECORD)
    assert (
        _count(
            "engagehub_agent_tasks_escalated_total",
            {"agent_type": "order_tracking", "reason": "dependency_unavailable"},
        )
        == before + 1
    )
    await redis.aclose()


def _task(event_id: str, conversation: str, text: str) -> EventEnvelope:
    return EventEnvelope(
        event_id=event_id,
        event_type=EventType.AGENT_TASK,
        conversation_id=conversation,
        tenant_id="acme",
        customer_id="u1",
        message_id=event_id,
        producer_service="agent-orchestrator",
        correlation_id=f"corr-{event_id}",
        payload={"text": text, "source_message_id": event_id, "language": "en", "intent": "faq"},
    )


async def test_uncommitted_work_is_redelivered_to_another_replica_once():
    kafka = InMemoryKafka(partitions=4, group_balancing=True)
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    topic = agent_task_topic("faq")
    group = "va-faq"
    first, store = await _worker("faq", kafka, redis)
    second, _ = await _worker("faq", kafka, redis)
    await store.create(SessionState(conversation_id="c1", session_id="s", tenant_id="acme", customer_id="u1"))
    await kafka.producer().publish(topic, _task("kept", "c1", "what's the warranty"))

    crashed = ConsumerRunner(
        kafka.consumer([topic], group), first.handle_task, group=group, producer=kafka.producer(), retry_base_seconds=0
    )
    crashed.commit = False
    await crashed.consumer.start()
    assert await crashed.process_once() == 1

    survivor = ConsumerRunner(
        kafka.consumer([topic], group),
        second.handle_task,
        group=group,
        producer=kafka.producer(),
        retry_base_seconds=0,
    )
    await crashed.consumer.stop()
    await survivor.consumer.start()
    assert await survivor.process_once() == 1
    replies = kafka.events(CHAT_MESSAGES)
    assert len(replies) == 1
    assert replies[0].payload["text"]
    await redis.aclose()


async def test_a_poison_task_is_retried_then_dead_lettered_and_the_next_task_proceeds():
    kafka = InMemoryKafka()
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    topic = agent_task_topic("faq")
    worker, store = await _worker("faq", kafka, redis)
    await store.create(SessionState(conversation_id="c1", session_id="s", tenant_id="acme", customer_id="u1"))
    producer = kafka.producer()
    await producer.publish(topic, _task("bad", "c1", "what's the warranty"))
    await producer.publish(topic, _task("good", "c1", "what are your hours"))
    attempts = {"bad": 0}

    async def handle(event, record):
        if event.event_id == "bad":
            attempts["bad"] += 1
            raise RuntimeError("worker exploded")
        await worker.handle_task(event, record)

    runner = ConsumerRunner(
        kafka.consumer([topic], "va-faq"),
        handle,
        group="va-faq",
        producer=producer,
        max_attempts=3,
        retry_base_seconds=0,
    )
    await runner.consumer.start()
    assert await runner.process_once() == 2
    assert attempts["bad"] == 3
    letters = kafka.events(DEAD_LETTER)
    assert len(letters) == 1 and "worker exploded" in letters[0].payload["reason"]
    assert letters[0].payload["consumer_group"] == "va-faq"
    replies = kafka.events(CHAT_MESSAGES)
    assert len(replies) == 1 and "8am" in replies[0].payload["text"]
    await redis.aclose()


async def test_two_replicas_in_one_group_split_the_tasks():
    kafka = InMemoryKafka(partitions=4, group_balancing=True)
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    topic = agent_task_topic("faq")
    group = "va-faq"
    left, store = await _worker("faq", kafka, redis)
    right, _ = await _worker("faq", kafka, redis)
    for name in ("c1", "c2", "c3", "c4"):
        await store.create(SessionState(conversation_id=name, session_id=name, tenant_id="acme", customer_id="u1"))
        await kafka.producer().publish(topic, _task(name, name, "what's the warranty"))

    runners = []
    for worker in (left, right):
        runner = ConsumerRunner(
            kafka.consumer([topic], group),
            worker.handle_task,
            group=group,
            producer=kafka.producer(),
            retry_base_seconds=0,
        )
        await runner.consumer.start()
        runners.append(runner)
    assignments = [kafka.assignment(runner.consumer) for runner in runners]
    assert assignments[0] and assignments[1]
    assert not (assignments[0] & assignments[1])
    for _ in range(5):
        await asyncio.gather(*(runner.process_once() for runner in runners))
    replies = kafka.events(CHAT_MESSAGES)
    assert len(replies) == 4
    assert {reply.conversation_id for reply in replies} == {"c1", "c2", "c3", "c4"}
    await redis.aclose()
