/**
 * A scripted stand-in for Chat Service's live-chat endpoint. Tests decide every server frame,
 * so they can produce replays, duplicates, pod changes and errors precisely.
 */
import type { SocketLike } from "../chat/live/types";

type Frame = Record<string, unknown>;

export class FakeSocket implements SocketLike {
  onopen: ((event: unknown) => void) | null = null;
  onmessage: ((event: { data: unknown }) => void) | null = null;
  onclose: ((event: { code: number; reason?: string }) => void) | null = null;
  onerror: ((event: unknown) => void) | null = null;
  readonly sent: Frame[] = [];
  closed = false;

  constructor(readonly url: string) {}

  send(data: string): void {
    this.sent.push(JSON.parse(data));
  }

  close(code = 1000): void {
    if (this.closed) return;
    this.closed = true;
    this.onclose?.({ code });
  }

  /** The server sends a frame. */
  push(frame: Frame): void {
    this.onmessage?.({ data: JSON.stringify({ tenant_id: "acme", conversation_id: "conv-1", timestamp: "2026-12-06T12:00:00Z", ...frame }) });
  }

  /** The connection breaks (no close frame). */
  drop(code = 1006): void {
    this.closed = true;
    this.onclose?.({ code });
  }

  framesOf(type: string): Frame[] {
    return this.sent.filter((frame) => frame.type === type);
  }
}

export class FakeLiveServer {
  readonly sockets: FakeSocket[] = [];

  factory = (url: string): SocketLike => {
    const socket = new FakeSocket(url);
    this.sockets.push(socket);
    queueMicrotask(() => socket.onopen?.({}));
    return socket;
  };

  get last(): FakeSocket {
    return this.sockets[this.sockets.length - 1];
  }

  /** ``accepted`` then ``synchronized``, with the given messages replayed in between. */
  welcome(socket: FakeSocket, { pod = "chat-pod-1", resume = 0, ack = 0, head = 0, replay = [] as Frame[], lifecycle = "connect", workflow = "virtual", agent = "" } = {}): void {
    socket.push({
      type: lifecycle,
      status: "accepted",
      pod,
      resume_after_sequence: resume,
      last_acknowledged_sequence: ack,
      head_sequence: head,
      workflow_state: workflow,
      assigned_agent_name: agent,
    });
    for (const frame of replay) socket.push({ ...frame, replayed: true });
    socket.push({ type: lifecycle, status: "synchronized", replayed_count: replay.length, through_sequence: head });
  }
}

export function serverMessage(sequence: number, text: string, overrides: Frame = {}): Frame {
  return {
    type: "message",
    message_id: `msg-${sequence}`,
    sequence_number: sequence,
    client_message_id: null,
    sender_id: "va-1",
    sender_type: "virtual_agent",
    sender_name: "Assistant",
    text,
    replayed: false,
    ...overrides,
  };
}

/** Let queued microtasks (socket opens) run. */
export async function flush(): Promise<void> {
  await Promise.resolve();
  await Promise.resolve();
}
