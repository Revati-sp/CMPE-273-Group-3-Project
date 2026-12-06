"""What each virtual agent is responsible for.

The reply text lives in ``agents.py``. This module is the contract the orchestrator,
the worker, and the demo use: intents, the services a handler calls, and where a
failure goes. Processing is at-least-once. The worker makes a repeated delivery of
the same task produce the same reply id, which is idempotent handling, not exactly-once.
"""

from __future__ import annotations

from dataclasses import dataclass

from engagehub_common.topics import AGENT_TYPES, agent_task_topic

IDEMPOTENCY = (
    "The reply is keyed by the source message id and the agent type. "
    "A redelivered task republishes that same reply. Kafka delivery is at-least-once."
)


@dataclass(frozen=True)
class AgentContract:
    agent_type: str
    display_name: str
    intents: tuple[str, ...]
    response: str
    backend_calls: tuple[str, ...]
    fallback: str
    on_error: str

    @property
    def topic(self) -> str:
        return agent_task_topic(self.agent_type)

    @property
    def consumer_group(self) -> str:
        return f"va-{self.agent_type}"


def _contract(**fields: str | tuple[str, ...]) -> AgentContract:
    return AgentContract(**fields)  # type: ignore[arg-type]


CONTRACTS: dict[str, AgentContract] = {
    item.agent_type: item
    for item in (
        _contract(
            agent_type="product_advisor",
            display_name="Product Advisor",
            intents=("product",),
            response="Search the catalog, then recommend popular products when nothing matches.",
            backend_calls=("product-service GET /products", "product-service GET /products/recommendations"),
            fallback="Ask the customer for more detail when the catalog and the recommendations are empty.",
            on_error="A product-service outage is handed to a person. The consumer retries other failures.",
        ),
        _contract(
            agent_type="order_tracking",
            display_name="Order Tracking",
            intents=("order",),
            response="Describe one order, or list recent orders when the message has no order number.",
            backend_calls=("order-service GET /orders/{id}", "order-service GET /orders"),
            fallback="Say the order was not found, or ask for an order number when the account has none.",
            on_error="An order-service outage is handed to a person.",
        ),
        _contract(
            agent_type="returns_refunds",
            display_name="Returns and Refunds",
            intents=("returns",),
            response="Open a return for a delivered order at or under $500 and notify the customer.",
            backend_calls=(
                "order-service GET /orders/{id}",
                "order-service GET /orders",
                "order-service POST /orders/{id}/returns",
            ),
            fallback="Ask for the order number. Refuse a return that has not been delivered.",
            on_error="Refunds over $500, and a failed return, are escalated. The return key is the source message id.",
        ),
        _contract(
            agent_type="billing",
            display_name="Billing",
            intents=("billing",),
            response="Read the invoice for an order. A disputed or duplicate charge is not resolved here.",
            backend_calls=("order-service GET /orders/{id}",),
            fallback="Ask which order the charge belongs to.",
            on_error="A dispute is escalated to a billing specialist. An order-service outage is handed to a person.",
        ),
        _contract(
            agent_type="technical_support",
            display_name="Technical Support",
            intents=("technical",),
            response="Give one troubleshooting step for power, network, sign-in, firmware, or a crash.",
            backend_calls=(),
            fallback="Ask for the symptom and any error message.",
            on_error="A follow-up that says the step did not work is escalated.",
        ),
        _contract(
            agent_type="faq",
            display_name="FAQ",
            intents=("faq",),
            response="Answer shipping, warranty, returns policy, hours, contact, and international shipping.",
            backend_calls=(),
            fallback="Ask the customer to rephrase, or to request a human.",
            on_error="No backend call. A handler exception is retried, then dead-lettered.",
        ),
        _contract(
            agent_type="complaint_management",
            display_name="Complaint Management",
            intents=("complaint",),
            response="Acknowledge the complaint and publish a complaint_logged notification.",
            backend_calls=("chat.notifications",),
            fallback="Invite the customer to describe what happened or to ask for a person.",
            on_error="The notification id is derived from the task, so a redelivery is not a second notification.",
        ),
        _contract(
            agent_type="supervisor",
            display_name="Supervisor",
            intents=("unknown",),
            response="Ask whether the request is a product, an order, a return, billing, or a technical problem.",
            backend_calls=("session-service history, only when handling chat.escalations",),
            fallback="The human queue, when a person is requested or both this agent and the specialist are down.",
            on_error="A second escalation does not open another handoff. History being down does not block it.",
        ),
    )
}


def contract_for(agent_type: str) -> AgentContract:
    try:
        return CONTRACTS[agent_type]
    except KeyError:
        raise ValueError(f"unknown agent type: {agent_type}") from None


assert set(CONTRACTS) == set(AGENT_TYPES)
