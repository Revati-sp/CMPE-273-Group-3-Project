"""WebSocket endpoints for the live-chat protocol (see app/live_protocol.py)."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from datetime import UTC, datetime, timedelta

from engagehub_common.auth import ROLE_ADMIN, Principal, TokenError, get_principal, verify_token
from engagehub_common.auth import ROLE_CUSTOMER as PRINCIPAL_CUSTOMER
from engagehub_common.events import new_id
from engagehub_common.logging_setup import bind_event_context
from fastapi import APIRouter, Depends, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from redis.exceptions import RedisError

from app.conversation_events import contiguous
from app.core import ChatCore, ConnectionRejected
from app.live_metrics import LIVE_HANDOVERS, LIVE_RECOVERY, LIVE_REPLAYED
from app.live_protocol import (
    CLOSE_BAD_REQUEST,
    CLOSE_FORBIDDEN,
    CLOSE_UNAUTHORIZED,
    ENDPOINT_ROLES,
    ERROR_TEXT,
    AcknowledgedFrame,
    ChatMessageFrame,
    LiveSession,
    ProtocolError,
    ReconnectFrame,
    TypingFrame,
    now_iso,
    parse_first,
    parse_json,
    parse_session,
)
from app.live_session import ROLE_AGENT, ROLE_CUSTOMER, LiveSessionTracker, LiveSessionUnavailable
from app.protocol import HelloFrame
from app.recovery_observability import (
    CONNECTIONS,
    DEDUPLICATED,
    HANDOVER_COMPLETED,
    HANDOVER_FAILED,
    RECONNECTS,
    RECOVERY_DURATION,
    REPLAYED,
    span,
)

log = logging.getLogger(__name__)
router = APIRouter()

FIRST_FRAME_TIMEOUT_SECONDS = 5
# chat_websocket_connections_total{result}: why an attempt did not become a session.
CONNECTION_RESULTS = {
    "ownership_busy": "ownership_busy",
    "server_draining": "server_draining",
    "temporarily_unavailable": "unavailable",
}
REJECTION_CODES = {4401: "unauthorized", 4403: "forbidden", 4404: "conversation_not_found"}


@router.websocket("/ws/customer/{tenant_id}/{conversation_id}")
async def customer_socket(websocket: WebSocket, tenant_id: str, conversation_id: str) -> None:
    await serve(websocket, "customer", tenant_id, conversation_id)


@router.websocket("/ws/agent/{tenant_id}/{conversation_id}")
async def agent_socket(websocket: WebSocket, tenant_id: str, conversation_id: str) -> None:
    await serve(websocket, "agent", tenant_id, conversation_id)


@router.get("/conversations/{conversation_id}/events")
async def conversation_events(
    conversation_id: str,
    request: Request,
    after_sequence: int = Query(default=0, ge=0),
    limit: int = Query(default=500, ge=1, le=5000),
    principal: Principal = Depends(get_principal),
) -> dict:
    """The conversation's committed events from the durable replay store
    (chat.conversation-events), in sequence order. Customers see only their own."""
    core: ChatCore = request.app.state.core
    try:
        session = await core._load_session(principal.tenant_id, conversation_id)
    except ConnectionRejected as exc:
        raise HTTPException(404 if exc.code == 4404 else 503, exc.reason) from exc
    except (RedisError, OSError) as exc:
        raise HTTPException(503, "session store unavailable") from exc
    if session.tenant_id != principal.tenant_id or (
        principal.role == PRINCIPAL_CUSTOMER and principal.subject != session.customer_id
    ):
        raise HTTPException(404, "conversation not found")
    store = request.app.state.kafka_replay.store
    events = await store.after(principal.tenant_id, conversation_id, after_sequence, limit)
    return {
        "tenant_id": principal.tenant_id,
        "conversation_id": conversation_id,
        "after_sequence": after_sequence,
        "contiguous_through": after_sequence + len(contiguous(events, after_sequence)),
        "events": [{**e.model_dump(mode="json"), "idempotency_key": e.idempotency_key} for e in events],
    }


@router.get("/live/stats")
async def live_stats(
    request: Request, hours: int = Query(default=24, ge=1, le=24 * 30), principal: Principal = Depends(get_principal)
) -> dict:
    """Session recovery statistics for the supervisor: this tenant's handovers (from the durable
    handover log, all pods) and the live connections on the pod that answers (pod-local)."""
    if principal.role != ROLE_ADMIN:
        raise HTTPException(403, "supervisors only")
    state = request.app.state
    since = datetime.now(UTC) - timedelta(hours=hours)
    handovers = await state.handover_log.stats(principal.tenant_id, since)
    entries = [e for e in state.live_connections.entries if e.session.tenant_id == principal.tenant_id]
    return {
        "tenant_id": principal.tenant_id,
        "window_hours": hours,
        "handovers": handovers,
        "this_pod": {
            "pod": state.core.pod,
            "live_sessions": len(entries),
            "draining": state.live_connections.draining,
        },
    }


@router.get("/live/{tenant_id}/{conversation_id}/status")
async def recovery_status(
    tenant_id: str, conversation_id: str, request: Request, principal: Principal = Depends(get_principal)
) -> dict:
    """Who owns the conversation, whether its lease is live, the latest handover, the cursor and
    what replay can serve. Read by scripts/chaos/live_chat_failover.py; customers see only their own."""
    state = request.app.state
    core: ChatCore = state.core
    if principal.tenant_id != tenant_id:
        raise HTTPException(404, "conversation not found")
    try:
        session = await core._load_session(tenant_id, conversation_id)
    except ConnectionRejected as exc:
        raise HTTPException(404 if exc.code == 4404 else 503, exc.reason) from exc
    except (RedisError, OSError) as exc:
        raise HTTPException(503, "session store unavailable") from exc
    if principal.role == PRINCIPAL_CUSTOMER and principal.subject != session.customer_id:
        raise HTTPException(404, "conversation not found")

    store = state.live_sessions
    now = store.clock()
    try:
        live = await store.get(tenant_id, conversation_id)
        redis_available = True
    except LiveSessionUnavailable:
        live, redis_available = None, False
    replay = state.kafka_replay
    cursor = await replay.cursor(tenant_id, conversation_id)
    stored = await replay.store.after(tenant_id, conversation_id, 0)
    history = [row for row in await state.handover_log.history(conversation_id) if row.tenant_id == tenant_id]
    owner = None
    if live is not None:
        lease_ms = max(0, int((live.owner_lease_expires_at - now) * 1000)) if live.owner_lease_expires_at else 0
        owner = {
            "pod": live.owner_pod,
            "generation": live.owner_generation,
            "lease_live": lease_ms > 0,
            "lease_remaining_ms": lease_ms,
            "seconds_since_owner_heartbeat": round(now - live.owner_heartbeat, 3) if live.owner_heartbeat else None,
            "previous_pod": live.previous_owner_pod,
        }
    return {
        "tenant_id": tenant_id,
        "conversation_id": conversation_id,
        "served_by": core.pod,
        "redis_available": redis_available,
        "state": live.state if live else None,
        "owner": owner,
        "workflow_state": session.workflow_state,
        "current_agent": {
            "type": session.assigned_agent_type,
            "id": session.assigned_agent_id,
            "name": session.assigned_agent_name,
        },
        "queue": {"state": session.queue_state, "position": session.queue_position},
        "customer_state": live.customer_state if live else None,
        "handover": live.handover if live else {},
        "cursor": {
            "last_acknowledged_sequence": cursor.sequence,
            "source": cursor.source,
            "last_delivered_sequence": live.last_delivered_sequence if live else None,
            "unacknowledged": len(live.unacknowledged_message_ids) if live else None,
        },
        "head_sequence": session.seq,
        "replay_store": {
            "events": len(stored),
            "contiguous_through": len(contiguous(stored, 0)),
        },
        "handover_history": [
            {"from_pod": r.from_pod, "to_pod": r.to_pod, "from_generation": r.from_generation,
             "to_generation": r.to_generation, "reason": r.reason, "state": r.state,
             "replayed_count": r.replayed_count, "error": r.error,
             "started_at": r.started_at.isoformat() if r.started_at else None,
             "completed_at": r.completed_at.isoformat() if r.completed_at else None}
            for r in history
        ],
    }  # fmt: skip


async def _reject(websocket: WebSocket, code: int, error: str, detail: str = "", **extra) -> None:
    """Explain the problem in an error frame, then close."""
    retryable = extra.pop("retryable", False)
    try:
        await websocket.send_json({"type": "error", "code": error, "message": detail or ERROR_TEXT.get(error, error),
                                   "retryable": retryable, **extra, "timestamp": now_iso()})  # fmt: skip
        await websocket.close(code=code, reason=error)
    except (RuntimeError, WebSocketDisconnect):
        pass


async def serve(websocket: WebSocket, endpoint: str, tenant_id: str, conversation_id: str) -> None:
    await websocket.accept()
    core: ChatCore = websocket.app.state.core
    settings = websocket.app.state.settings

    async def refuse(code: int, error: str, detail: str = "", **extra) -> None:
        """A connection attempt that does not become a session, counted by why."""
        CONNECTIONS.labels(endpoint, CONNECTION_RESULTS.get(error, "rejected")).inc()
        await _reject(websocket, code, error, detail, **extra)

    try:
        text = await asyncio.wait_for(websocket.receive_text(), FIRST_FRAME_TIMEOUT_SECONDS)
    except (TimeoutError, WebSocketDisconnect, RuntimeError, KeyError):
        await refuse(CLOSE_UNAUTHORIZED, "unauthorized")
        return
    try:
        first = parse_first(parse_json(text))
        principal = verify_token(settings.jwt_secret, first.token, settings.jwt_algorithm)
    except ProtocolError as exc:
        code = CLOSE_UNAUTHORIZED if exc.code == "unauthorized" else CLOSE_BAD_REQUEST
        await refuse(code, exc.code, exc.detail)
        return
    except TokenError:
        await refuse(CLOSE_UNAUTHORIZED, "unauthorized")
        return

    if principal.tenant_id != tenant_id or principal.role not in ENDPOINT_ROLES[endpoint]:
        await refuse(CLOSE_FORBIDDEN, "forbidden")
        return
    if (first.tenant_id not in (None, tenant_id)) or (first.conversation_id not in (None, conversation_id)):
        await refuse(CLOSE_BAD_REQUEST, "conversation_mismatch",
                      "tenant_id and conversation_id must match the URL.")  # fmt: skip
        return

    bind_event_context(tenant_id=tenant_id, conversation_id=conversation_id)
    session = LiveSession(principal, tenant_id, conversation_id, websocket.send_json, websocket.close)
    session.gateway_url = settings.public_gateway_url
    live_connections = getattr(websocket.app.state, "live_connections", None)
    if live_connections is not None and live_connections.draining:
        # Terminating: take no new sessions. The client reconnects through the gateway,
        # which now routes to another replica (this pod's readiness already fails).
        await refuse(1013, "server_draining", retryable=True)
        return
    if isinstance(first, ReconnectFrame):
        session.lifecycle = "reconnect"
    hello = HelloFrame(
        type="hello",
        token=first.token,
        conversation_id=conversation_id,
        # A plain connect resumes from the server's record of the last acknowledgement.
        last_seen_seq=first.last_seen_sequence if isinstance(first, ReconnectFrame) else None,
    )

    # Ownership comes first: only an authorised participant may claim, and the replay
    # starts only once this pod holds the conversation (docs/session-handover.md).
    try:
        core._authorize_connection(principal, await core._load_session(tenant_id, conversation_id))
    except ConnectionRejected as exc:
        await refuse(exc.code, REJECTION_CODES.get(exc.code, "temporarily_unavailable"), exc.reason,
                      retryable=exc.retryable)  # fmt: skip
        return
    except (RedisError, OSError) as exc:
        log.warning("cannot open live-chat connection", extra={"error": repr(exc)})
        await refuse(1013, "temporarily_unavailable", "Try again shortly.", retryable=True)
        return
    if endpoint == "customer" and not isinstance(first, ReconnectFrame):
        await resume_from_cursor(websocket, core, principal, hello)
    tracker = new_tracker(websocket, core, session, endpoint, principal)
    claim = await tracker.claim()
    claimed_at = time.monotonic()
    if claim is not None and not claim.claimed:
        await refuse(1013, "ownership_busy", retryable=True, retry_after_ms=claim.retry_after_ms,
                      owner_pod=claim.previous_owner_pod)  # fmt: skip
        return
    handover_log = websocket.app.state.handover_log
    if claim is not None and claim.handover:
        await handover_log.started(tenant_id, conversation_id, core.pod, claim)
    session.tracker = tracker
    handover = claim is not None and claim.handover
    recovery = contextlib.ExitStack()  # the handover span: claim, replay and completion
    if handover:
        recovery.enter_context(span("chat.session.handover", tenant_id=tenant_id, conversation_id=conversation_id,
                                    pod_id=core.pod, owner_generation=claim.generation, reason=claim.reason,
                                    from_pod=claim.previous_owner_pod))  # fmt: skip

    try:
        conn = await core.open_connection(principal, hello, session.from_core, session.close)
    except ConnectionRejected as exc:
        await recovery_failed(tracker, handover_log, claim, f"rejected: {exc.reason}")
        recovery.close()
        error = REJECTION_CODES.get(exc.code, "temporarily_unavailable")
        await refuse(exc.code, error, exc.reason, retryable=exc.retryable)
        return
    except (RedisError, OSError) as exc:
        log.warning("cannot open live-chat connection", extra={"error": repr(exc)})
        await recovery_failed(tracker, handover_log, claim, repr(exc))
        recovery.close()
        await refuse(1013, "temporarily_unavailable", "Try again shortly.", retryable=True)
        return
    except Exception as exc:
        await recovery_failed(tracker, handover_log, claim, repr(exc))
        recovery.close()
        raise
    CONNECTIONS.labels(endpoint, "accepted").inc()
    conn.owner_generation = tracker.generation or None
    reconnect_kind = (
        "reconnect_frame" if isinstance(first, ReconnectFrame)
        else "resume" if claim is not None and claim.existed and claim.generation > 1 and endpoint == "customer"
        else None
    )  # fmt: skip
    if reconnect_kind:
        RECONNECTS.labels(endpoint, reconnect_kind).inc()

    clean = False
    renewer = None
    entry = None
    try:
        await finish_recovery(conn, session, tracker)
        LIVE_REPLAYED.inc(session.replayed_count)
        if tracker.superseded:
            # A newer generation claimed the conversation while this replay ran.
            if handover:
                HANDOVER_FAILED.labels(claim.reason).inc()
            await session.reject_stale(conn)
        else:
            elapsed = time.monotonic() - claimed_at
            if handover:
                await handover_log.completed(conversation_id, claim.generation, session.replayed_count)
                LIVE_HANDOVERS.labels(claim.reason, "completed").inc()
                LIVE_RECOVERY.observe(elapsed)
                HANDOVER_COMPLETED.labels(claim.reason).inc()
            if handover or reconnect_kind:
                RECOVERY_DURATION.labels("handover" if handover else "reconnect").observe(elapsed)
            if tracker.role == ROLE_CUSTOMER:
                tracker.log(
                    "handover completed" if handover else "session synchronized",
                    recovery_state="handover_completed" if handover else "synchronized",
                    sequence_number=tracker.delivered_through or None, replayed_count=session.replayed_count,
                    recovery_seconds=round(elapsed, 4), reconnect=reconnect_kind,
                )  # fmt: skip
        recovery.close()
        if tracker.owns_cursor:
            renewer = asyncio.create_task(renew_lease(tracker, session, conn), name="live-lease-renewal")
        entry = live_connections.add(session, conn, tracker) if live_connections is not None else None
        while not conn.closed:
            text = await websocket.receive_text()
            await tracker.heartbeat()
            await handle(core, conn, session, text)
    except WebSocketDisconnect as exc:
        clean = exc.code in (1000, 1001)
    except (RedisError, OSError) as exc:
        log.warning("live-chat connection dropped", extra={"error": repr(exc)})
        await _reject(websocket, 1013, "temporarily_unavailable", "Reconnect shortly.", retryable=True)
    finally:
        recovery.close()
        if renewer is not None:
            renewer.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await renewer
        if entry is not None:
            live_connections.remove(entry)
        if entry is None or not entry.handed_off:  # a hand-off has already persisted the session
            await tracker.disconnect(clean=clean)
        await core.close_connection(conn, clean=clean)


def renewal_interval(tracker: LiveSessionTracker) -> float:
    """Renew well inside the lease, so one missed renewal does not lose it."""
    return max(0.05, min(tracker.heartbeat_interval, tracker.store.lease_seconds / 3))


async def renew_lease(tracker: LiveSessionTracker, session: LiveSession, conn) -> None:
    """The owner's heartbeat, independent of client traffic: the lease lives exactly as long as
    this pod keeps running and reaching Redis. A paused, partitioned or crashed pod stops
    renewing, its lease expires, and another pod may claim the conversation. If this pod
    finds it was fenced meanwhile (for example after a pause), it closes the socket."""
    while not conn.closed:
        await asyncio.sleep(renewal_interval(tracker))
        await tracker.heartbeat(force=True)
        if tracker.superseded:
            await session.reject_stale(conn)
            return


async def resume_from_cursor(websocket, core: ChatCore, principal, hello: HelloFrame) -> None:
    """A plain connect resumes after the customer's last acknowledgement. Read the Redis
    cursor, falling back to the compacted snapshot topic, and use it if it is ahead of what
    the support-chat session remembers (for example after Redis lost that session)."""
    replay = getattr(websocket.app.state, "kafka_replay", None)
    if replay is None:
        return
    cursor = await replay.cursor(principal.tenant_id, hello.conversation_id)
    if cursor.sequence == 0:
        return
    try:
        stored = await core.store.participant_ack(principal.tenant_id, hello.conversation_id, principal.subject)
    except (RedisError, OSError):
        stored = 0
    if cursor.sequence > stored:
        log.info("resuming from replay cursor", extra={"sequence": cursor.sequence, "source": cursor.source})
        hello.last_seen_seq = cursor.sequence


def new_tracker(websocket, core: ChatCore, session: LiveSession, endpoint: str, principal) -> LiveSessionTracker:
    snapshots = getattr(websocket.app.state, "live_snapshots", None)
    return LiveSessionTracker(
        websocket.app.state.live_sessions,
        session.tenant_id,
        session.conversation_id,
        role=ROLE_CUSTOMER if endpoint == "customer" else ROLE_AGENT,
        pod=core.pod,
        connection_id=new_id(),
        participant_id=principal.subject,
        heartbeat_interval=websocket.app.state.settings.live_heartbeat_seconds,
        on_change=snapshots.publish_current if snapshots is not None else None,
    )


async def recovery_failed(tracker: LiveSessionTracker, handover_log, claim, error: str) -> None:
    """The claim succeeded but the connection could not be opened: record it and let go of the lease."""
    if claim is not None and claim.handover:
        LIVE_HANDOVERS.labels(claim.reason, "failed").inc()
        HANDOVER_FAILED.labels(claim.reason).inc()
    tracker.log("recovery failed", level=logging.WARNING, recovery_state="recovery_failed",
                error_code="recovery_failed", error=error[:300])  # fmt: skip
    if tracker.owns_cursor:
        await tracker.fail(error)
        if claim is not None and claim.handover:
            await handover_log.failed(tracker.conversation_id, claim.generation, error)
    else:
        await tracker.disconnect(clean=False)


async def finish_recovery(conn, session: LiveSession, tracker: LiveSessionTracker) -> None:
    """After the opening replay: record what it delivered, resend buffered frames, complete the claim."""
    for sequence, message_id in session.sent_before_claim:
        await tracker.delivered(sequence, message_id)
    session.sent_before_claim.clear()
    for sequence, frame in await tracker.drain():
        # Frames whose send failed on an earlier socket. Usually the replay already resent them.
        if sequence not in conn.sent:
            conn.sent.add(sequence)
            await session.send({**frame, "replayed": True})
            await tracker.delivered(sequence, frame["message_id"])
            REPLAYED.labels("pending_buffer").inc()
        else:
            DEDUPLICATED.labels("pending_overlap").inc()
    await tracker.complete()


WRITE_FRAMES = (ChatMessageFrame, AcknowledgedFrame, TypingFrame)


async def handle(core: ChatCore, conn, session: LiveSession, text: str) -> None:
    """Validate one client frame and pass it to ChatCore, inside a chat.websocket.message span."""
    tracker = session.tracker
    with span("chat.websocket.message", tenant_id=session.tenant_id, conversation_id=session.conversation_id,
              pod_id=tracker.pod if tracker else None,
              owner_generation=tracker.generation if tracker and tracker.generation else None) as current:  # fmt: skip
        await _handle(core, conn, session, text, current)


async def _handle(core: ChatCore, conn, session: LiveSession, text: str, current) -> None:
    try:
        frame = parse_session(parse_json(text))
        session.check_scope(frame)
        core_frame = session.to_core(frame)
        current.set_attribute("engagehub.frame_type", frame.type)
    except ProtocolError as exc:
        current.set_attribute("engagehub.error_code", exc.code)
        await session.error(exc.code, exc.detail, client_message_id=exc.client_message_id)
        return
    if isinstance(frame, WRITE_FRAMES) and session.tracker is not None and not await session.tracker.verify():
        # Fenced: another pod claimed the conversation with a newer generation. Nothing is written.
        current.set_attribute("engagehub.error_code", "stale_owner")
        await session.reject_stale(conn, client_message_id=getattr(frame, "client_message_id", None))
        return
    if isinstance(frame, ReconnectFrame):
        # The client says it is missing everything after last_seen_sequence, so resend those
        # even if this socket already sent them (they may have been lost in transit).
        conn.sent = {seq for seq in conn.sent if seq <= frame.last_seen_sequence}
    errors_before = session.errors_seen
    await core.handle_frame(conn, core_frame)
    if isinstance(frame, AcknowledgedFrame) and session.errors_seen == errors_before:
        await session.tracker.acknowledge(frame.sequence_number, frame.message_id)
        await session.send(
            session.envelope(
                "acknowledged",
                status="recorded",
                sequence_number=frame.sequence_number,
                message_id=frame.message_id,
            )
        )
