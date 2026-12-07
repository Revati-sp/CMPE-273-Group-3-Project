"""The supervisor console's read API: /supervisor/* (gateway: /api/supervisor/*), admins only.

Human agents and the queue come from this service; virtual agents from the agent orchestrator,
conversations from session-service and session recovery from chat-service, each called with the
supervisor's own token, so every service still applies its own tenant checks. A section whose
service cannot be reached is returned as ``{"available": false, "error": ...}`` instead of failing
the whole response.
"""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
from engagehub_common.auth import ROLE_ADMIN, Principal, require_roles
from fastapi import APIRouter, Depends, Request

router = APIRouter(prefix="/supervisor")
supervisor_only = require_roles(ROLE_ADMIN)
LONG_WAIT_SECONDS = 120


async def _fetch(request: Request, url: str, params: dict | None = None) -> dict:
    headers = {"Authorization": request.headers["authorization"], "X-Correlation-ID": request.state.correlation_id}
    http: httpx.AsyncClient = request.app.state.http
    try:
        response = await http.get(url, headers=headers, params=params)
    except httpx.HTTPError as exc:
        return {"available": False, "error": type(exc).__name__}
    if response.status_code != 200:
        return {"available": False, "error": f"HTTP {response.status_code}"}
    return {"available": True, "data": response.json()}


def _waited(iso: str | None, now: datetime) -> int:
    if not iso:
        return 0
    started = datetime.fromisoformat(iso)
    if started.tzinfo is None:
        started = started.replace(tzinfo=UTC)
    return max(0, int((now - started).total_seconds()))


async def _human_agents(request: Request, principal: Principal) -> dict:
    agents = await request.app.state.queue.list_agents(principal.tenant_id)
    counts = {status: 0 for status in ("available", "busy", "unavailable", "offline")}
    for agent in agents:
        if agent["enabled"]:
            counts[agent["status"]] = counts.get(agent["status"], 0) + 1
    enabled = [a for a in agents if a["enabled"]]
    return {
        "agents": agents,
        "counts": counts,
        "all_busy": bool(enabled) and all(a["status"] == "busy" for a in enabled),
        "none_available": counts["available"] == 0,
    }


async def _queue(request: Request, principal: Principal) -> dict:
    entries = (await request.app.state.queue.overview(principal.tenant_id))["entries"]
    now = datetime.now(UTC)
    waiting = [e for e in entries if e["status"] == "waiting"]
    for position, entry in enumerate(waiting, start=1):
        entry["position"] = position
    for entry in entries:
        entry["waiting_seconds"] = (
            _waited(entry["enqueued_at"], now) if entry["status"] in ("waiting", "offered") else 0
        )
    longest = max((e["waiting_seconds"] for e in entries if e["status"] in ("waiting", "offered")), default=0)
    return {
        "entries": entries,
        "summary": {
            "waiting": len(waiting),
            "offered": sum(1 for e in entries if e["status"] == "offered"),
            "assigned": sum(1 for e in entries if e["status"] in ("assigned", "escalated")),
            "empty": not waiting,
            "longest_wait_seconds": longest,
            "waiting_too_long": sum(1 for e in waiting if e["waiting_seconds"] > LONG_WAIT_SECONDS),
        },
    }


@router.get("/human-agents")
async def human_agents(request: Request, principal: Principal = Depends(supervisor_only)) -> dict:
    return await _human_agents(request, principal)


@router.get("/queue")
async def queue(request: Request, principal: Principal = Depends(supervisor_only)) -> dict:
    return await _queue(request, principal)


@router.get("/virtual-agents")
async def virtual_agents(request: Request, principal: Principal = Depends(supervisor_only)) -> dict:
    settings = request.app.state.settings
    return await _fetch(request, f"{settings.agent_orchestrator_url}/agents/status")


@router.get("/conversations")
async def conversations(
    request: Request, status: str | None = None, principal: Principal = Depends(supervisor_only)
) -> dict:
    """The tenant's conversations (session-service) with each one's human-queue state."""
    settings = request.app.state.settings
    params = {"limit": 200, **({"status": status} if status else {})}
    listed = await _fetch(request, f"{settings.session_service_url}/conversations", params)
    if not listed["available"]:
        return listed
    queue_state = {e["conversation_id"]: e for e in (await _queue(request, principal))["entries"]}
    rows = []
    for conversation in listed["data"]:
        entry = queue_state.get(conversation["id"])
        rows.append(
            {
                **conversation,
                "queue": None
                if entry is None
                else {
                    "status": entry["status"],
                    "position": entry.get("position"),
                    "waiting_seconds": entry["waiting_seconds"],
                    "offered_to": entry["offered_to_name"] or entry["offered_to"],
                    "assigned_to": entry["assigned_to_name"] or entry["assigned_to"],
                    "reason": entry["reason"],
                    "sentiment": entry["sentiment"],
                    "frustrated": entry["frustrated"],
                },
            }
        )
    return {"available": True, "conversations": rows}


@router.get("/metrics")
async def metrics(request: Request, principal: Principal = Depends(supervisor_only)) -> dict:
    """One summary for the console: human agents, the queue, virtual agents and session recovery."""
    settings = request.app.state.settings
    humans = await _human_agents(request, principal)
    queue_summary = (await _queue(request, principal))["summary"]
    virtual = await _fetch(request, f"{settings.agent_orchestrator_url}/agents/status")
    recovery = await _fetch(request, f"{settings.chat_service_url}/live/stats")
    virtual_summary = {"available": virtual["available"]}
    if virtual["available"]:
        agents = virtual["data"]["agents"]
        virtual_summary.update(
            {
                "online": sum(1 for a in agents if a["online"]),
                "total": len(agents),
                "failing": [a["agent_type"] for a in agents if a["health"] != "healthy"],
                "active_conversations": sum(a["active_conversations"] for a in agents),
                "replies": sum(a["completed"] for a in agents),
                "failed_messages": sum(a["failed"] for a in agents),
                "escalations": sum(a["escalations"] for a in agents),
            }
        )
    else:
        virtual_summary["error"] = virtual["error"]
    return {
        "tenant_id": principal.tenant_id,
        "generated_at": datetime.now(UTC).isoformat(),
        "human_agents": {
            "counts": humans["counts"],
            "all_busy": humans["all_busy"],
            "none_available": humans["none_available"],
        },
        "queue": queue_summary,
        "virtual_agents": virtual_summary,
        "session_recovery": recovery["data"] if recovery["available"] else recovery,
    }
