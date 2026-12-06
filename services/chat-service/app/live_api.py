"""WebSocket endpoints for the live-chat protocol (see app/live_protocol.py)."""

from __future__ import annotations

import asyncio
import logging

from engagehub_common.auth import TokenError, verify_token
from engagehub_common.events import new_id
from engagehub_common.logging_setup import bind_event_context
from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from redis.exceptions import RedisError

from app.core import ChatCore, ConnectionRejected
from app.live_protocol import (
    CLOSE_BAD_REQUEST,
    CLOSE_FORBIDDEN,
    CLOSE_UNAUTHORIZED,
    ENDPOINT_ROLES,
    ERROR_TEXT,
    AcknowledgedFrame,
    LiveSession,
    ProtocolError,
    ReconnectFrame,
    now_iso,
    parse_first,
    parse_json,
    parse_session,
)
from app.live_session import ROLE_AGENT, ROLE_CUSTOMER, LiveSessionTracker
from app.protocol import HelloFrame

log = logging.getLogger(__name__)
router = APIRouter()

FIRST_FRAME_TIMEOUT_SECONDS = 5
REJECTION_CODES = {4401: "unauthorized", 4403: "forbidden", 4404: "conversation_not_found"}


@router.websocket("/ws/customer/{tenant_id}/{conversation_id}")
async def customer_socket(websocket: WebSocket, tenant_id: str, conversation_id: str) -> None:
    await serve(websocket, "customer", tenant_id, conversation_id)


@router.websocket("/ws/agent/{tenant_id}/{conversation_id}")
async def agent_socket(websocket: WebSocket, tenant_id: str, conversation_id: str) -> None:
    await serve(websocket, "agent", tenant_id, conversation_id)


async def _reject(websocket: WebSocket, code: int, error: str, detail: str = "") -> None:
    """Explain the problem in an error frame, then close."""
    try:
        await websocket.send_json({"type": "error", "code": error, "message": detail or ERROR_TEXT.get(error, error),
                                   "retryable": False, "timestamp": now_iso()})  # fmt: skip
        await websocket.close(code=code, reason=error)
    except (RuntimeError, WebSocketDisconnect):
        pass


async def serve(websocket: WebSocket, endpoint: str, tenant_id: str, conversation_id: str) -> None:
    await websocket.accept()
    core: ChatCore = websocket.app.state.core
    settings = websocket.app.state.settings

    try:
        text = await asyncio.wait_for(websocket.receive_text(), FIRST_FRAME_TIMEOUT_SECONDS)
    except (TimeoutError, WebSocketDisconnect, RuntimeError, KeyError):
        await _reject(websocket, CLOSE_UNAUTHORIZED, "unauthorized")
        return
    try:
        first = parse_first(parse_json(text))
        principal = verify_token(settings.jwt_secret, first.token, settings.jwt_algorithm)
    except ProtocolError as exc:
        code = CLOSE_UNAUTHORIZED if exc.code == "unauthorized" else CLOSE_BAD_REQUEST
        await _reject(websocket, code, exc.code, exc.detail)
        return
    except TokenError:
        await _reject(websocket, CLOSE_UNAUTHORIZED, "unauthorized")
        return

    if principal.tenant_id != tenant_id or principal.role not in ENDPOINT_ROLES[endpoint]:
        await _reject(websocket, CLOSE_FORBIDDEN, "forbidden")
        return
    if (first.tenant_id not in (None, tenant_id)) or (first.conversation_id not in (None, conversation_id)):
        await _reject(websocket, CLOSE_BAD_REQUEST, "conversation_mismatch",
                      "tenant_id and conversation_id must match the URL.")  # fmt: skip
        return

    bind_event_context(tenant_id=tenant_id, conversation_id=conversation_id)
    session = LiveSession(principal, tenant_id, conversation_id, websocket.send_json, websocket.close)
    if isinstance(first, ReconnectFrame):
        session.lifecycle = "reconnect"
    hello = HelloFrame(
        type="hello",
        token=first.token,
        conversation_id=conversation_id,
        # A plain connect resumes from the server's record of the last acknowledgement.
        last_seen_seq=first.last_seen_sequence if isinstance(first, ReconnectFrame) else None,
    )
    try:
        conn = await core.open_connection(principal, hello, session.from_core, session.close)
    except ConnectionRejected as exc:
        error = REJECTION_CODES.get(exc.code, "temporarily_unavailable")
        await _reject(websocket, exc.code, error, exc.reason)
        return
    except (RedisError, OSError) as exc:
        log.warning("cannot open live-chat connection", extra={"error": repr(exc)})
        await _reject(websocket, 1013, "temporarily_unavailable", "Try again shortly.")
        return

    session.tracker = await start_tracking(websocket, core, conn, session, endpoint, principal)
    clean = False
    try:
        while not conn.closed:
            text = await websocket.receive_text()
            await session.tracker.heartbeat()
            await handle(core, conn, session, text)
    except WebSocketDisconnect as exc:
        clean = exc.code in (1000, 1001)
    except (RedisError, OSError) as exc:
        log.warning("live-chat connection dropped", extra={"error": repr(exc)})
        await _reject(websocket, 1013, "temporarily_unavailable", "Reconnect shortly.")
    finally:
        await session.tracker.disconnect(clean=clean)
        await core.close_connection(conn, clean=clean)


async def start_tracking(websocket, core: ChatCore, conn, session: LiveSession, endpoint: str, principal):
    """Claim the Redis session, record what the opening replay delivered, resend buffered frames."""
    settings = websocket.app.state.settings
    tracker = LiveSessionTracker(
        websocket.app.state.live_sessions,
        session.tenant_id,
        session.conversation_id,
        role=ROLE_CUSTOMER if endpoint == "customer" else ROLE_AGENT,
        pod=core.pod,
        connection_id=new_id(),
        participant_id=principal.subject,
        heartbeat_interval=settings.live_heartbeat_seconds,
    )
    await tracker.claim()
    for sequence, message_id in session.sent_before_claim:
        await tracker.delivered(sequence, message_id)
    session.sent_before_claim.clear()
    for sequence, frame in await tracker.drain():
        # Frames whose send failed on an earlier socket. Usually the replay already resent them.
        if sequence not in conn.sent:
            conn.sent.add(sequence)
            await session.send({**frame, "replayed": True})
            await tracker.delivered(sequence, frame["message_id"])
    await tracker.activate()
    return tracker


async def handle(core: ChatCore, conn, session: LiveSession, text: str) -> None:
    """Validate one client frame and pass it to ChatCore. Problems become error frames."""
    try:
        frame = parse_session(parse_json(text))
        session.check_scope(frame)
        core_frame = session.to_core(frame)
    except ProtocolError as exc:
        await session.error(exc.code, exc.detail, client_message_id=exc.client_message_id)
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
