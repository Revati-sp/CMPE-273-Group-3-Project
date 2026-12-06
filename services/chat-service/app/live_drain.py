"""Graceful termination for the live-chat endpoints.

Kubernetes stops a pod in this order (deploy/k8s/chat-service/deployment.yaml):

1. The preStop hook calls ``POST /internal/drain``. Readiness fails at once, so the pod
   leaves the Service endpoints, and :meth:`LiveConnections.start_drain` begins:
   - **No new sessions**: the live endpoints refuse new connections with ``server_draining``
     (close 1013, retryable); the client reconnects through the gateway to another replica.
   - **Existing connections drain**: for ``LIVE_DRAIN_GRACE_SECONDS`` they keep working, so
     a message being sent or acknowledged can finish.
   - **Hand-off**: each remaining connection's session is persisted (customer marked
     disconnected, state ``reconnecting``, owner lease released, snapshot published to the
     compacted ``chat.live-session-state`` topic), then the client is told to reconnect
     (``reconnect`` frame, status ``required``, reason ``server_draining``) and the socket is
     closed with 1012. Because the lease is released, another replica claims the session
     at once (handover reason ``released``) and replays after the last acknowledgement.
2. The preStop hook keeps sleeping, then SIGTERM arrives; the lifespan shutdown calls
   :meth:`LiveConnections.shutdown`, which hands off anything still open the same way.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass

log = logging.getLogger(__name__)

DRAIN_REASON = "server_draining"


@dataclass(eq=False)
class LiveEntry:
    session: object  # app.live_protocol.LiveSession
    conn: object  # app.core.Connection
    tracker: object  # app.live_session.LiveSessionTracker
    handed_off: bool = False


class LiveConnections:
    """The live-chat connections on this pod, and its draining state."""

    def __init__(self, grace_seconds: float = 3.0) -> None:
        self.grace_seconds = grace_seconds
        self.entries: set[LiveEntry] = set()
        self.draining = False
        self._task: asyncio.Task | None = None

    def add(self, session, conn, tracker) -> LiveEntry:
        entry = LiveEntry(session, conn, tracker)
        self.entries.add(entry)
        return entry

    def remove(self, entry: LiveEntry) -> None:
        self.entries.discard(entry)

    def start_drain(self) -> None:
        """Called from POST /internal/drain. Returns at once; the hand-off runs in the background."""
        if self.draining:
            return
        self.draining = True
        log.info("live chat draining", extra={"connections": len(self.entries), "grace_seconds": self.grace_seconds})
        self._task = asyncio.create_task(self._drain_after_grace(), name="live-drain")

    async def _drain_after_grace(self) -> None:
        await asyncio.sleep(self.grace_seconds)
        await self.hand_off_all()

    async def hand_off_all(self) -> int:
        entries = [e for e in list(self.entries) if not e.handed_off]
        for entry in entries:
            await self.hand_off(entry)
        if entries:
            log.info("live sessions handed off", extra={"count": len(entries)})
        return len(entries)

    async def hand_off(self, entry: LiveEntry) -> None:
        """Persist the session and release ownership, then send the client elsewhere."""
        if entry.handed_off:
            return
        entry.handed_off = True
        tracker = entry.tracker
        if hasattr(tracker, "log"):
            tracker.log("live session handed off", recovery_state="handed_off", error_code="server_draining",
                        sequence_number=getattr(tracker, "acknowledged_through", None) or None)  # fmt: skip
        try:
            # Persist first: Redis state and the compacted snapshot are written, and the lease
            # is released, before the client can reach another replica.
            await entry.tracker.disconnect(clean=False)
        except Exception:
            log.warning("could not persist live session before shutdown", exc_info=True)
        try:
            await entry.conn.shut(1012, DRAIN_REASON)
        except Exception:
            log.debug("socket already closed", exc_info=True)

    async def shutdown(self) -> None:
        """Lifespan shutdown (after SIGTERM): stop the drain timer and hand off what is left."""
        self.draining = True
        if self._task is not None and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        await self.hand_off_all()
