"""PostgreSQL audit trail of live-session ownership handovers (table chat_session_handovers).

Redis is the authority for who owns a conversation right now (app/live_session.py).
This log keeps the history: which pod took over from which, at which generation, why,
and whether the recovery completed or failed. Writes are best effort: a database
problem is logged and never blocks the customer's connection.
"""

from __future__ import annotations

import logging

from engagehub_common.events import utcnow
from sqlalchemy import select, update
from sqlalchemy.exc import SQLAlchemyError

from app.live_session import STATE_HANDOVER_COMPLETED, STATE_HANDOVER_STARTED, STATE_RECOVERY_FAILED, Claim
from app.replies.models import HandoverRecord

log = logging.getLogger(__name__)


class HandoverLog:
    def __init__(self, db) -> None:
        self.db = db

    async def started(self, tenant_id: str, conversation_id: str, to_pod: str, claim: Claim) -> None:
        values = {
            "tenant_id": tenant_id,
            "conversation_id": conversation_id,
            "from_pod": claim.previous_owner_pod,
            "to_pod": to_pod,
            "from_generation": claim.generation - 1,
            "to_generation": claim.generation,
            "reason": claim.reason,
            "state": STATE_HANDOVER_STARTED,
            "started_at": utcnow(),
        }
        try:
            async with self.db.session() as session:
                await self.db.insert_ignore(session, HandoverRecord, values)
        except (SQLAlchemyError, OSError) as exc:
            log.warning("cannot record handover", extra={"conversation_id": conversation_id, "error": repr(exc)})

    async def completed(self, conversation_id: str, generation: int, replayed_count: int) -> None:
        await self._finish(conversation_id, generation, state=STATE_HANDOVER_COMPLETED,
                           replayed_count=replayed_count, completed_at=utcnow())  # fmt: skip

    async def failed(self, conversation_id: str, generation: int, error: str) -> None:
        await self._finish(conversation_id, generation, state=STATE_RECOVERY_FAILED, error=error[:2000])

    async def _finish(self, conversation_id: str, generation: int, **values) -> None:
        try:
            async with self.db.session() as session:
                await session.execute(
                    update(HandoverRecord)
                    .where(HandoverRecord.conversation_id == conversation_id)
                    .where(HandoverRecord.to_generation == generation)
                    .values(**values)
                )
        except (SQLAlchemyError, OSError) as exc:
            log.warning("cannot update handover", extra={"conversation_id": conversation_id, "error": repr(exc)})

    async def history(self, conversation_id: str) -> list[HandoverRecord]:
        async with self.db.session() as session:
            result = await session.execute(
                select(HandoverRecord)
                .where(HandoverRecord.conversation_id == conversation_id)
                .order_by(HandoverRecord.to_generation)
            )
            return list(result.scalars())

    async def stats(self, tenant_id: str, since) -> dict:
        """Handovers of one tenant: totals by state and reason, recovery time, replayed messages."""
        async with self.db.session() as session:
            rows = list(
                (
                    await session.execute(
                        select(HandoverRecord)
                        .where(HandoverRecord.tenant_id == tenant_id, HandoverRecord.started_at >= since)
                        .order_by(HandoverRecord.started_at.desc())
                    )
                ).scalars()
            )
        by_state: dict[str, int] = {}
        by_reason: dict[str, int] = {}
        durations = []
        for row in rows:
            by_state[row.state] = by_state.get(row.state, 0) + 1
            by_reason[row.reason] = by_reason.get(row.reason, 0) + 1
            if row.completed_at and row.started_at:
                durations.append((row.completed_at - row.started_at).total_seconds())
        return {
            "total": len(rows),
            "by_state": by_state,
            "by_reason": by_reason,
            "replayed_messages": sum(r.replayed_count or 0 for r in rows),
            "average_recovery_seconds": round(sum(durations) / len(durations), 3) if durations else None,
            "recent": [
                {
                    "conversation_id": r.conversation_id, "from_pod": r.from_pod, "to_pod": r.to_pod,
                    "reason": r.reason, "state": r.state, "replayed_count": r.replayed_count,
                    "started_at": r.started_at.isoformat() if r.started_at else None,
                }
                for r in rows[:10]
            ],
        }  # fmt: skip
