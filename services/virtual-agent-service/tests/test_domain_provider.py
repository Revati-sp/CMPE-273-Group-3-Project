"""DOMAIN_PROVIDER: a company's own product and order system behind the same agents."""

import textwrap
from types import SimpleNamespace

import pytest
from app.agents import AGENT_CLASSES, AgentTask
from app.clients import DomainClient, build_domain
from engagehub_common.config import ServiceSettings


@pytest.fixture
def company(tmp_path, monkeypatch):
    (tmp_path / "acme_commerce.py").write_text(
        textwrap.dedent("""
        class Shop:
            def __init__(self, settings):
                self.settings = settings
            async def search_products(self, tenant_id, customer_id, *, query="", max_price=None):
                return [{"id": "x1", "name": "Acme Kayak", "price": 499.0, "description": "", "stock": 2}]
            async def recommendations(self, tenant_id, customer_id, *, max_price=None):
                return []
            async def get_order(self, tenant_id, customer_id, order_id):
                return {"id": order_id, "status": "shipped", "total": 10.0, "tracking_number": "T-1",
                        "estimated_delivery": "2026-12-24", "items": []}
            async def list_orders(self, tenant_id, customer_id):
                return []
            async def create_return(self, tenant_id, customer_id, order_id, reason, idempotency_key):
                return None

        class Incomplete:
            def __init__(self, settings):
                pass
            async def get_order(self, tenant_id, customer_id, order_id):
                return None
    """)
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    return "acme_commerce"


def test_http_is_the_default():
    assert isinstance(build_domain(ServiceSettings(service_name="va")), DomainClient)


async def test_a_company_order_system_answers_through_the_order_tracking_agent(company):
    domain = build_domain(SimpleNamespace(domain_provider=f"{company}:Shop"))
    agent = AGENT_CLASSES["order_tracking"](domain)
    reply = await agent.respond(
        AgentTask(tenant_id="acme", customer_id="u1", text="Where is ORD-77?", source_message_id="m1")
    )
    assert "ORD-77" in reply.text


def test_an_incomplete_provider_is_refused_at_start_up(company):
    with pytest.raises(TypeError, match="missing"):
        build_domain(SimpleNamespace(domain_provider=f"{company}:Incomplete"))
