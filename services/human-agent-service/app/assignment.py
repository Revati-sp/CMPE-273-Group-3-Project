"""Pure assignment logic: who gets the next conversation, and how long is the wait.

Two strategies, selected by ``HUMAN_AGENT_ASSIGNMENT_STRATEGY``:

- ``production_capacity_aware`` (the default): an agent is eligible when they are enabled,
  online, Available, in this tenant, under ``max_concurrent``, and have not rejected this
  conversation. The least-loaded eligible agent gets the offer. Equal load goes to whoever
  came online first, then ``assignment_order``, then the agent ID. Names are never special.
- ``demo_fixed_order``: the same eligibility, but the offer goes to the lowest
  ``assignment_order``. The classroom seed uses 1 for Alice and 2 for Bob, so Alice is tried
  first and Bob second. This strategy is for that demonstration only.

The queue itself stays strictly first in, first out (``enqueued_at``, then the entry ID).
"""

from __future__ import annotations

from datetime import UTC, datetime

from app.models import STATUS_AVAILABLE, HumanAgent, QueueEntry

DEMO_FIXED_ORDER = "demo_fixed_order"
PRODUCTION_CAPACITY_AWARE = "production_capacity_aware"
ASSIGNMENT_STRATEGIES = (PRODUCTION_CAPACITY_AWARE, DEMO_FIXED_ORDER)

NEVER = datetime.max.replace(tzinfo=UTC)


def capacity_of(agent) -> int:
    """How many open conversations this agent may hold. A missing or empty value is one."""
    value = getattr(agent, "max_concurrent", None)
    if isinstance(value, int) and value > 0:
        return value
    return 1


def eligible(agent: HumanAgent, entry: QueueEntry, workload: dict[str, int], presence: dict[str, datetime]) -> bool:
    return (
        agent.tenant_id == entry.tenant_id
        and agent.status == STATUS_AVAILABLE
        and getattr(agent, "enabled", True) is not False
        and agent.id in presence
        and workload.get(agent.id, 0) < capacity_of(agent)
        and agent.id not in (entry.rejected_by or [])
    )


def assignment_rank(agent: HumanAgent, presence: dict[str, datetime], workload: dict[str, int], strategy: str) -> tuple:
    order = getattr(agent, "assignment_order", None)
    order = order if order is not None else 1_000_000
    if strategy == DEMO_FIXED_ORDER:
        return (order, agent.id)
    online_since = presence.get(agent.id, NEVER)
    if online_since.tzinfo is None:
        online_since = online_since.replace(tzinfo=UTC)
    return (workload.get(agent.id, 0), online_since, order, agent.id)


def pick_agent(
    entry: QueueEntry,
    agents: list[HumanAgent],
    workload: dict[str, int],
    presence: dict[str, datetime],
    strategy: str = PRODUCTION_CAPACITY_AWARE,
) -> HumanAgent | None:
    """The first eligible agent under ``strategy``, or None when nobody has a free slot."""
    candidates = [a for a in agents if eligible(a, entry, workload, presence)]
    if not candidates:
        return None
    return min(candidates, key=lambda a: assignment_rank(a, presence, workload, strategy))


def estimate_wait_seconds(
    position: int,
    agents: list[HumanAgent],
    average_handle_seconds: int,
    workload: dict[str, int] | None = None,
) -> int:
    """Conversations ahead, divided by the free slots on Available agents."""
    used = workload or {}
    slots = 0
    for agent in agents:
        if agent.status != STATUS_AVAILABLE or getattr(agent, "enabled", True) is False:
            continue
        slots += max(0, capacity_of(agent) - used.get(getattr(agent, "id", ""), 0))
    return int(position * average_handle_seconds / max(slots, 1))
