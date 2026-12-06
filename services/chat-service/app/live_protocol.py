"""Live-chat WebSocket protocol for customers and support agents (protocol version 1).

Endpoints:

    /ws/customer/{tenant_id}/{conversation_id}   customers (role "customer")
    /ws/agent/{tenant_id}/{conversation_id}      support agents (roles "agent" and "admin")

This module defines the frames and translates between them and ChatCore, which is the
engine behind the existing /ws support chat. Messages therefore go through the same
path: sequence numbers assigned in Redis, publication to Kafka (chat.messages, keyed
by conversation), replay from Redis and the durable history after a reconnect, and
duplicate suppression by client_message_id. The /ws endpoint is unchanged.

Message types (docs/chat-websocket-protocol.md has examples):

    client -> server: connect, reconnect, message, typing, acknowledged, ping
    server -> client: connect, reconnect, message, typing, delivered, acknowledged, error, pong
"""

from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Annotated, Literal

from engagehub_common.auth import ROLE_ADMIN, ROLE_AGENT, ROLE_CUSTOMER, Principal
from engagehub_common.events import utcnow
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

from app.protocol import MAX_MESSAGE_CHARS

log = logging.getLogger(__name__)

PROTOCOL_VERSION = "1"
ID_PATTERN = r"^[A-Za-z0-9._:-]{1,64}$"

# Close codes. 4400-4499 mean "do not reconnect without fixing something"; 1012 and 1013
# mean "reconnect" (to another replica, or after a short wait).
CLOSE_BAD_REQUEST = 4400
CLOSE_UNAUTHORIZED = 4401
CLOSE_FORBIDDEN = 4403
CLOSE_NOT_FOUND = 4404
CLOSE_SUPERSEDED = 4409
CLOSE_SERVICE_RESTART = 1012

ENDPOINT_ROLES = {"customer": (ROLE_CUSTOMER,), "agent": (ROLE_AGENT, ROLE_ADMIN)}
SENDER_TYPE_FOR_ROLE = {ROLE_CUSTOMER: "customer", ROLE_AGENT: "human_agent", ROLE_ADMIN: "human_agent"}

ERROR_TEXT = {
    "invalid_json": "The frame is not valid JSON.",
    "invalid_message": "The frame does not match the protocol.",
    "unsupported_type": "This message type is not supported here.",
    "tenant_mismatch": "tenant_id does not match the connection.",
    "conversation_mismatch": "conversation_id does not match the connection.",
    "sender_mismatch": "sender_id or sender_type does not match the authenticated user.",
    "already_connected": "This connection is already open; send reconnect to resynchronise.",
    "unauthorized": "A valid token is required in the first frame.",
    "forbidden": "This user cannot open this conversation on this endpoint.",
    "conversation_not_found": "The conversation does not exist.",
    "conversation_resolved": "This conversation is resolved; the message was not sent.",
    "not_assigned": "Only the assigned agent can send messages in this conversation.",
    "read_only": "Administrators can read conversations but not send messages.",
    "temporarily_unavailable": "The message was not stored. Send it again with the same client_message_id.",
    "invalid_ack": "That sequence number has not been sent to this connection.",
    "superseded": "This conversation was opened by a newer connection for the same user.",
    "ownership_busy": "Another server still owns this conversation. Reconnect after retry_after_ms.",
    "server_draining": "This server is shutting down and accepts no new sessions. Reconnect now.",
    "stale_owner": "This server no longer owns the conversation; the write was rejected. Reconnect to resume.",
}


class ClientFrame(BaseModel):
    model_config = ConfigDict(extra="forbid")

    timestamp: datetime | None = None  # the client's clock; informational only


class ConnectFrame(ClientFrame):
    type: Literal["connect"]
    token: str = Field(min_length=1)
    tenant_id: str | None = None
    conversation_id: str | None = None
    protocol_version: str = PROTOCOL_VERSION


class ReconnectFrame(ClientFrame):
    """First frame after a lost connection, or later in a session to request a resync."""

    type: Literal["reconnect"]
    token: str | None = None  # required when it is the first frame
    tenant_id: str | None = None
    conversation_id: str | None = None
    last_seen_sequence: int = Field(ge=0)  # highest sequence the client already has, in order
    protocol_version: str = PROTOCOL_VERSION


class ChatMessageFrame(ClientFrame):
    type: Literal["message"]
    tenant_id: str
    conversation_id: str
    client_message_id: str = Field(pattern=ID_PATTERN, min_length=8)  # idempotency key
    text: str = Field(min_length=1, max_length=MAX_MESSAGE_CHARS)
    sender_id: str | None = None
    sender_type: str | None = None


class TypingFrame(ClientFrame):
    type: Literal["typing"]
    tenant_id: str
    conversation_id: str
    is_typing: bool
    sender_id: str | None = None
    sender_type: str | None = None


class AcknowledgedFrame(ClientFrame):
    """The client has received and stored everything up to this sequence number."""

    type: Literal["acknowledged"]
    tenant_id: str
    conversation_id: str
    sequence_number: int = Field(ge=1)
    message_id: str = ""


class PingFrame(ClientFrame):
    type: Literal["ping"]


FirstFrame = TypeAdapter(Annotated[ConnectFrame | ReconnectFrame, Field(discriminator="type")])
SessionFrame = TypeAdapter(
    Annotated[
        ChatMessageFrame | TypingFrame | AcknowledgedFrame | ReconnectFrame | PingFrame | ConnectFrame,
        Field(discriminator="type"),
    ]
)
KNOWN_TYPES = {"connect", "reconnect", "message", "typing", "acknowledged", "ping"}


class ProtocolError(Exception):
    def __init__(self, code: str, detail: str = "", *, client_message_id: str | None = None) -> None:
        super().__init__(code)
        self.code = code
        self.detail = detail or ERROR_TEXT.get(code, code)
        self.client_message_id = client_message_id


def now_iso() -> str:
    return utcnow().isoformat().replace("+00:00", "Z")


def parse_json(text: str) -> dict:
    try:
        raw = json.loads(text)
    except ValueError as exc:
        raise ProtocolError("invalid_json") from exc
    if not isinstance(raw, dict):
        raise ProtocolError("invalid_json", "A frame must be a JSON object.")
    return raw


def describe(exc: ValidationError) -> str:
    """Short, client-safe description of what is wrong with a frame."""
    parts = []
    for error in exc.errors()[:5]:
        location = ".".join(str(p) for p in error["loc"] if not isinstance(p, int)) or "frame"
        parts.append(f"{location}: {error['msg']}")
    return "; ".join(parts)


def parse_first(raw: dict) -> ConnectFrame | ReconnectFrame:
    if raw.get("type") not in ("connect", "reconnect"):
        raise ProtocolError("invalid_message", "The first frame must be connect or reconnect.")
    try:
        frame = FirstFrame.validate_python(raw)
    except ValidationError as exc:
        raise ProtocolError("invalid_message", describe(exc)) from exc
    if not frame.token:
        raise ProtocolError("unauthorized")
    return frame


def parse_session(raw: dict):
    kind = raw.get("type")
    if kind not in KNOWN_TYPES:
        raise ProtocolError("unsupported_type", f"Unsupported message type: {kind!r}.",
                            client_message_id=_client_id(raw))  # fmt: skip
    try:
        return SessionFrame.validate_python(raw)
    except ValidationError as exc:
        raise ProtocolError("invalid_message", describe(exc), client_message_id=_client_id(raw)) from exc


def _client_id(raw: dict) -> str | None:
    value = raw.get("client_message_id")
    return value if isinstance(value, str) else None


class LiveSession:
    """One connection: checks frames against the connection and translates ChatCore's frames."""

    def __init__(
        self,
        principal: Principal,
        tenant_id: str,
        conversation_id: str,
        send_json: Callable[[dict], Awaitable[None]],
        close_socket: Callable[..., Awaitable[None]],
    ) -> None:
        self.principal = principal
        self.tenant_id = tenant_id
        self.conversation_id = conversation_id
        self._send_json = send_json
        self._close_socket = close_socket
        self.sender_type = SENDER_TYPE_FOR_ROLE[principal.role]
        self.lifecycle = "connect"  # "connect" or "reconnect": names the frames of the current (re)synchronisation
        self.errors_seen = 0
        # Redis session state (app/live_session.py). Until the connection has claimed the
        # session, messages sent during the opening replay are remembered here.
        self.tracker = None
        self.sent_before_claim: list[tuple[int, str]] = []
        self.replayed_count = 0
        self.gateway_url = ""  # public gateway to reconnect through (PUBLIC_GATEWAY_URL), if configured
        # Several tasks may decide to close the same socket at once (the lease renewer and the
        # message handler can both notice that this pod was fenced). Only the first one closes it;
        # after that nothing more is sent, since sending on a closed socket raises.
        self.socket_closed = False

    # Server -> client

    def envelope(self, frame_type: str, **fields) -> dict:
        return {"type": frame_type, "tenant_id": self.tenant_id, "conversation_id": self.conversation_id,
                "timestamp": now_iso(), **fields}  # fmt: skip

    async def send(self, frame: dict) -> None:
        if self.socket_closed:
            return
        await self._send_json(frame)

    async def _close_once(self, code: int, reason: str) -> None:
        if self.socket_closed:
            return
        self.socket_closed = True
        await self._close_socket(code=code, reason=reason)

    async def error(self, code: str, detail: str = "", *, client_message_id=None, retryable=False) -> None:
        self.errors_seen += 1
        await self.send(
            self.envelope(
                "error",
                code=code,
                message=detail or ERROR_TEXT.get(code, code),
                retryable=retryable,
                client_message_id=client_message_id,
            )
        )

    async def from_core(self, frame: dict) -> None:
        """Translate a ChatCore frame into this protocol and send it."""
        kind = frame.get("type")
        if kind == "welcome":
            await self.send(
                self.envelope(
                    self.lifecycle,
                    status="accepted",
                    protocol_version=PROTOCOL_VERSION,
                    session_id=frame["session_id"],
                    sender_id=self.principal.subject,
                    sender_type=self.sender_type,
                    pod=frame["pod"],
                    resume_after_sequence=frame["resume_after_seq"],
                    last_acknowledged_sequence=frame["last_ack_seq"],
                    head_sequence=frame["head_seq"],
                    workflow_state=frame["workflow_state"],
                    assigned_agent_id=frame["assigned_agent_id"],
                    assigned_agent_name=frame["assigned_agent_name"],
                    migrated=frame["migrated"],
                )
            )
        elif kind == "message":
            message = self._message(frame)
            try:
                await self.send(message)
            except Exception:
                # The socket broke: keep the frame for the reconnect instead of losing it silently.
                if self.tracker is not None:
                    await self.tracker.buffer(message["sequence_number"], message)
                raise
            if self.tracker is None:
                self.sent_before_claim.append((message["sequence_number"], message["message_id"]))
            else:
                await self.tracker.delivered(message["sequence_number"], message["message_id"])
        elif kind == "replay_complete":
            self.replayed_count = frame["count"]
            await self.send(
                self.envelope(
                    self.lifecycle,
                    # "incomplete": the durable history was unreachable; send reconnect again shortly.
                    status="synchronized" if frame["complete"] else "incomplete",
                    replayed_count=frame["count"],
                    through_sequence=frame["through_seq"],
                )
            )
        elif kind == "message_ack":
            message = frame["message"]
            await self.send(
                self.envelope(
                    "delivered",
                    client_message_id=frame["client_message_id"],
                    message_id=message["message_id"],
                    sequence_number=message["sequence_number"],
                    sender_id=self.principal.subject,
                    sender_type=self.sender_type,
                    duplicate=frame["duplicate"],
                )
            )
        elif kind == "typing":
            await self.send(
                self.envelope(
                    "typing",
                    sender_id=frame.get("participant", ""),
                    sender_type=SENDER_TYPE_FOR_ROLE.get(frame.get("role", ""), frame.get("role", "")),
                    is_typing=bool(frame.get("is_typing")),
                )
            )
        elif kind == "error":
            await self.error(
                frame.get("code", "error"),
                frame.get("detail", ""),
                client_message_id=frame.get("client_message_id"),
                retryable=bool(frame.get("retryable")),
            )
        elif kind == "pong":
            await self.send(self.envelope("pong"))
        elif kind == "state" and frame.get("event_type") == "conversation_resolved" and self.tracker is not None:
            await self.tracker.close()
        # "state" frames (assignment changes) are not part of this protocol: the same changes
        # arrive as system messages ("Alice has joined the conversation") on the log.

    def _message(self, frame: dict) -> dict:
        sender = frame.get("sender") or {}
        return {
            "type": "message",
            "tenant_id": self.tenant_id,
            "conversation_id": self.conversation_id,
            "message_id": frame["message_id"],
            "sequence_number": frame["sequence_number"],
            "client_message_id": frame.get("client_message_id"),
            "sender_id": sender.get("id", ""),
            "sender_type": sender.get("type", ""),
            "sender_name": sender.get("name", ""),
            "text": frame["text"],
            "metadata": frame.get("metadata", {}),
            "replayed": frame.get("replayed", False),
            "timestamp": frame["timestamp"].replace("+00:00", "Z"),
        }

    async def close(self, code: int, reason: str = "") -> None:
        """ChatCore closes a socket for these reasons; say why in a frame first, never silently."""
        if self.socket_closed:
            return
        try:
            if code == CLOSE_SERVICE_RESTART:
                why = "server_draining" if reason == "server_draining" else "server_restarting"
                frame = self.envelope("reconnect", status="required", reason=why)
                if self.gateway_url:
                    frame["reconnect_url"] = (
                        f"{self.gateway_url.rstrip('/').replace('http', 'ws', 1)}"
                        f"/ws/{'agent' if self.sender_type == 'human_agent' else 'customer'}"
                        f"/{self.tenant_id}/{self.conversation_id}"
                    )
                await self.send(frame)
            elif code == CLOSE_SUPERSEDED:
                await self.error("superseded")
        except Exception:
            log.debug("could not send the close reason", exc_info=True)
        await self._close_once(code, reason)

    async def reject_stale(self, conn, *, client_message_id=None) -> None:
        """This pod lost ownership (fenced by a newer generation): refuse the write and close."""
        conn.closed = True
        if self.socket_closed:
            return
        try:
            await self.error("stale_owner", client_message_id=client_message_id, retryable=True)
        except Exception:
            log.debug("could not send the close reason", exc_info=True)
        await self._close_once(CLOSE_SUPERSEDED, "stale_owner")

    # Client -> server

    def check_scope(self, frame) -> None:
        """A frame must name this connection's tenant and conversation, and the caller as sender."""
        client_id = getattr(frame, "client_message_id", None)
        tenant = getattr(frame, "tenant_id", None)
        conversation = getattr(frame, "conversation_id", None)
        if tenant is not None and tenant != self.tenant_id:
            raise ProtocolError("tenant_mismatch", client_message_id=client_id)
        if conversation is not None and conversation != self.conversation_id:
            raise ProtocolError("conversation_mismatch", client_message_id=client_id)
        sender_id = getattr(frame, "sender_id", None)
        sender_type = getattr(frame, "sender_type", None)
        if (sender_id is not None and sender_id != self.principal.subject) or (
            sender_type is not None and sender_type != self.sender_type
        ):
            raise ProtocolError("sender_mismatch", client_message_id=client_id)

    def to_core(self, frame) -> dict | None:
        """The equivalent ChatCore frame, or None for frames handled here."""
        if isinstance(frame, ChatMessageFrame):
            return {"type": "message", "client_message_id": frame.client_message_id, "text": frame.text}
        if isinstance(frame, TypingFrame):
            return {"type": "typing", "is_typing": frame.is_typing}
        if isinstance(frame, AcknowledgedFrame):
            return {"type": "ack", "up_to_seq": frame.sequence_number, "message_id": frame.message_id}
        if isinstance(frame, ReconnectFrame):
            self.lifecycle = "reconnect"
            return {"type": "resync", "after_seq": frame.last_seen_sequence}
        if isinstance(frame, PingFrame):
            return {"type": "ping"}
        if isinstance(frame, ConnectFrame):
            raise ProtocolError("already_connected")
        return None
