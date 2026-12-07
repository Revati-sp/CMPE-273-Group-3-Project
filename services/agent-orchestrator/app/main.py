"""Agent orchestrator: classification and routing."""

import time

from engagehub_common.agent_stats import AgentStats
from engagehub_common.auth import ROLE_ADMIN, ROLE_AGENT, Principal, require_roles
from engagehub_common.config import ServiceSettings
from engagehub_common.llm import get_llm_provider
from engagehub_common.service import Runtime, create_service_app
from engagehub_common.session.store import SessionStore
from engagehub_common.topics import AGENT_TYPES, CHAT_MESSAGES, agent_task_topic
from fastapi import APIRouter, Depends, FastAPI, Request

from app.orchestrator import CustomerTierClient, Orchestrator

router = APIRouter()


@router.get("/agents/availability")
async def availability(request: Request, _: Principal = Depends(require_roles(ROLE_AGENT, ROLE_ADMIN))) -> dict:
    settings = request.app.state.settings
    live = await request.app.state.store.live_workers(settings.worker_heartbeat_ttl_seconds)
    return {agent: {"live_workers": live.get(agent, 0)} for agent in AGENT_TYPES}


AGENT_NAMES = {
    "product_advisor": "Product Advisor",
    "order_tracking": "Order Tracking",
    "returns_refunds": "Returns and Refunds",
    "billing": "Billing",
    "technical_support": "Technical Support",
    "faq": "FAQ",
    "complaint_management": "Complaint Management",
    "supervisor": "Supervisor",
}
STALE_HEARTBEAT_SECONDS = 60
DEGRADED_FAILURE_RATE = 0.2


@router.get("/agents/status")
async def agent_status(request: Request, principal: Principal = Depends(require_roles(ROLE_ADMIN))) -> dict:
    """Every virtual agent for the supervisor console: workers and heartbeats (Redis), the task
    topic, and this tenant's activity recorded by the workers (engagehub_common.agent_stats)."""
    settings = request.app.state.settings
    store: SessionStore = request.app.state.store
    beats = await store.worker_heartbeats(settings.worker_heartbeat_ttl_seconds)
    stats = await AgentStats(store.redis).snapshot(principal.tenant_id, list(AGENT_TYPES))
    now = time.time()
    agents = []
    for agent in AGENT_TYPES:
        beat = beats.get(agent, {"live_workers": 0, "last_heartbeat": None})
        s = stats[agent]
        attempts = s["completed"] + s["failed"]
        failure_rate = s["failed"] / attempts if attempts else 0.0
        online = beat["live_workers"] > 0
        if not online:
            health = "offline"
        elif failure_rate >= DEGRADED_FAILURE_RATE or (
            beat["last_heartbeat"] is not None and now - beat["last_heartbeat"] > STALE_HEARTBEAT_SECONDS
        ):
            health = "degraded"
        else:
            health = "healthy"
        agents.append(
            {
                "agent_type": agent,
                "name": AGENT_NAMES.get(agent, agent),
                "kafka_topic": agent_task_topic(agent),
                "consumer_group": f"va-{agent}",
                "live_workers": beat["live_workers"],
                "last_heartbeat": beat["last_heartbeat"],
                "online": online,
                "busy": s["in_flight"] > 0,
                "health": health,
                "failure_rate": round(failure_rate, 3),
                **s,
            }
        )
    return {"tenant_id": principal.tenant_id, "generated_at": now, "agents": agents}


def create_app(runtime: Runtime | None = None, tiers=None) -> FastAPI:
    settings = ServiceSettings(service_name="agent-orchestrator")

    async def setup(app: FastAPI, rt: Runtime) -> None:
        store = SessionStore(rt.redis, settings.session_ttl_seconds)
        app.state.store = store
        orchestrator = Orchestrator(
            settings, store, rt.producer, get_llm_provider(settings.llm_provider), tiers or CustomerTierClient(settings)
        )
        app.state.orchestrator = orchestrator
        rt.add_consumer([CHAT_MESSAGES], "agent-orchestrator", orchestrator.handle_event)

    app = create_service_app(
        "EngageHub Agent Orchestrator", settings, runtime=runtime, kafka=True, redis=True, setup=setup
    )
    app.include_router(router)
    return app
