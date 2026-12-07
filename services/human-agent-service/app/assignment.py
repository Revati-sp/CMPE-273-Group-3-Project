"""Pure assignment logic: who gets the next conversation, and how long is the wait.

The demo rules (docs/support-portals.md):

- An agent is offered a conversation only when they are enabled, online (a live heartbeat),
  Available, and have no open offer and no active conversation: one conversation at a time.
- Among those, the agent who came online first gets it; the configured ``assignment_order``
  (Alice 1, Bob 2) breaks ties, then the agent ID. Language, skills, load and idle time are
  not used, so the order is deterministic.
- The queue is strictly first in, first out (``enqueued_at``, then the entry ID).
"""

from __future__ import annotations

from datetime import UTC, datetime

from app.models import STATUS_AVAILABLE, HumanAgent, QueueEntry

NEVER = datetime.max.replace(tzinfo=UTC)


def eligible(agent: HumanAgent, entry: QueueEntry, workload: dict[str, int], presence: dict[str, datetime]) -> bool:
    return (
        agent.tenant_id == entry.tenant_id
        and agent.status == STATUS_AVAILABLE
        and getattr(agent, "enabled", True) is not False
        and agent.id in presence
        and workload.get(agent.id, 0) == 0
        and agent.id not in (entry.rejected_by or [])
    )


def assignment_rank(agent: HumanAgent, presence: dict[str, datetime]) -> tuple:
    online_since = presence.get(agent.id, NEVER)
    if online_since.tzinfo is None:
        online_since = online_since.replace(tzinfo=UTC)
    order = getattr(agent, "assignment_order", None)
    return (online_since, order if order is not None else 1_000_000, agent.id)


def pick_agent(
    entry: QueueEntry, agents: list[HumanAgent], workload: dict[str, int], presence: dict[str, datetime]
) -> HumanAgent | None:
    """The first eligible agent by (came online first, assignment order, ID), or None."""
    candidates = [a for a in agents if eligible(a, entry, workload, presence)]
    if not candidates:
        return None
    return min(candidates, key=lambda a: assignment_rank(a, presence))


def estimate_wait_seconds(position: int, agents: list[HumanAgent], average_handle_seconds: int) -> int:
    """Rough estimate: the conversations ahead divided by the agents who can take one."""
    capacity = sum(1 for a in agents if a.status == STATUS_AVAILABLE and getattr(a, "enabled", True) is not False)
    return int(position * average_handle_seconds / max(capacity, 1))
