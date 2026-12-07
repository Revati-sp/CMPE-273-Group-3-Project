"""Handlers answer from the checked-in fixture, not from order-service."""

from pathlib import Path

import httpx
from app.agents import AgentTask, OrderTrackingAgent, ReturnsRefundsAgent
from app.clients import ORDER_FIXTURE, DomainClient
from engagehub_common.config import ServiceSettings

DEMO_PHRASES = (Path(__file__).resolve().parents[3] / "demo" / "phrases.txt").read_text().splitlines()


def _refuse_network(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"order client called the network: {request.method} {request.url}")


def _client() -> DomainClient:
    return DomainClient(
        ServiceSettings(service_name="virtual-agent-service"),
        transport=httpx.MockTransport(_refuse_network),
        order_fixture=ORDER_FIXTURE,
    )


async def _close(client: DomainClient) -> None:
    await client.orders.aclose()
    await client.products.aclose()


def test_demo_phrases_are_the_december_script():
    assert DEMO_PHRASES == [
        "Where is order 1001?",
        "I also want to return it.",
        "This is unacceptable, get me a manager.",
    ]


async def test_another_tenant_cannot_read_the_acme_order():
    client = _client()
    try:
        reply = await OrderTrackingAgent(client).respond(
            AgentTask("globex", "cust-globex-pat", "Where is order 1001?", "m9")
        )
    finally:
        await _close(client)
    assert "couldn't find order ORD-1001" in reply.text


async def test_where_is_order_1001_comes_back_delivered_from_the_fixture():
    client = _client()
    try:
        reply = await OrderTrackingAgent(client).respond(AgentTask("acme", "cust-acme-dana", DEMO_PHRASES[0], "m1"))
    finally:
        await _close(client)

    assert "ORD-1001 is delivered" in reply.text
    assert reply.metadata["order_id"] == "ORD-1001"


async def test_an_already_open_return_is_reported_instead_of_failing():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(409, json={"detail": "a return is already open for this order"})
        return httpx.Response(200, json=[{
            "id": "RET-3A85FF25", "order_id": "ORD-1001", "status": "open", "refund_amount": 189.0,
        }])

    client = DomainClient(
        ServiceSettings(service_name="virtual-agent-service", jwt_secret="test-secret-test-secret-test-secret"),
        transport=httpx.MockTransport(handler),
    )
    try:
        created = await client.create_return("acme", "cust-acme-dana", "ORD-1001", "return it", "m1")
    finally:
        await _close(client)
    assert created == {
        "id": "RET-3A85FF25", "order_id": "ORD-1001", "status": "open", "refund_amount": 189.0,
    }


async def test_i_also_want_to_return_it_opens_the_fixture_order():
    client = _client()
    try:
        reply = await ReturnsRefundsAgent(client).respond(AgentTask("acme", "cust-acme-dana", DEMO_PHRASES[1], "m2"))
    finally:
        await _close(client)

    assert reply.text.startswith("Return RET-1001 is open for order ORD-1001.")
    assert reply.metadata == {"order_id": "ORD-1001", "return_id": "RET-1001"}
