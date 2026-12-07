#!/usr/bin/env python3
"""Live-chat failover demonstration: one Chat Service instance becomes unavailable mid-conversation.

Docker Compose (two chat-service replicas, see docker-compose.yml):

    docker compose up -d --build
    pip install -r scripts/requirements.txt
    python scripts/chaos/live_chat_failover.py                    # freeze the customer's pod (docker pause)
    python scripts/chaos/live_chat_failover.py --mode partition   # detach it from the network
    python scripts/chaos/live_chat_failover.py --mode kill        # SIGKILL, no clean shutdown
    python scripts/chaos/live_chat_failover.py --mode stop        # graceful stop (SIGTERM)

Kubernetes (see "Chaos recovery workflow" in the README):

    kubectl -n engagehub port-forward svc/api-gateway 18080:8080 &
    python scripts/chaos/live_chat_failover.py --platform kubernetes --namespace engagehub --mode kill
    python scripts/chaos/live_chat_failover.py --platform kubernetes --namespace engagehub --mode isolate

What it proves, each step checked (non-zero exit on the first failure):
  1. A customer starts a conversation and a human agent (Alice) takes it.
  2. Several messages are exchanged; the customer acknowledges only some.
  3. The Chat Service instance that owns the conversation becomes unavailable.
  4. Alice keeps writing; the customer reconnects through the gateway.
  5. A healthy instance detects the unavailable owner (its lease is no longer renewed, or it
     was released) and claims the session with a higher owner generation.
  6. Messages after the last acknowledged sequence are replayed,
  7. in sequence order,
  8. and none is duplicated: not in the log, not on the new socket, and the client's retry of
     a message is recognised as a duplicate.
  9. The conversation continues. The failed instance is restored, and the recovery status
     and the failure and recovery metrics are printed.

Safety: only the chosen chat-service container or pod is touched, and it is always restored
(unpaused, reconnected, restarted, or the isolation removed), even when a check fails.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TENANT = "acme"
HANDOFF_PHRASE = (ROOT / "demo" / "phrases.txt").read_text().splitlines()[2]  # "... get me a manager."
METRIC_PREFIX = "engagehub_live_"
ISOLATION_POLICY = "engagehub-chaos-isolate"
ISOLATION_LABEL = "engagehub.io/chaos"


class DemoFailure(AssertionError):
    pass


def step(number, text: str) -> None:
    print(f"\n[{number}] {text}", flush=True)


def check(condition: bool, message: str) -> None:
    if not condition:
        raise DemoFailure(message)
    print(f"    ok  {message}", flush=True)


# Pure logic (unit-tested in scripts/tests/test_live_chat_failover.py)


def merge_transcript(frames: list[dict]) -> tuple[list[dict], int]:
    """What the customer's screen shows: every message once, ordered by sequence number.

    ``frames`` are message frames and ``delivered`` frames (the customer's own messages), in
    arrival order. A sequence number already shown is dropped (the protocol's client rule);
    the number of such drops is returned. Two different messages with one sequence number
    would be a server bug and raise.
    """
    shown: dict[int, dict] = {}
    dropped = 0
    for frame in frames:
        seq = frame["sequence_number"]
        if seq in shown:
            if shown[seq]["message_id"] != frame["message_id"]:
                raise DemoFailure(f"sequence {seq} carried two different messages")
            dropped += 1
            continue
        shown[seq] = frame
    return [shown[s] for s in sorted(shown)], dropped


def transcript_problems(transcript: list[dict], head_sequence: int) -> list[str]:
    """Everything the server committed (1..head) must be on screen, in order, each once."""
    problems = []
    seqs = [f["sequence_number"] for f in transcript]
    if seqs != sorted(seqs):
        problems.append(f"out of order: {seqs}")
    missing = sorted(set(range(1, head_sequence + 1)) - set(seqs))
    if missing:
        problems.append(f"missing sequences {missing}")
    extra = sorted(set(seqs) - set(range(1, head_sequence + 1)))
    if extra:
        problems.append(f"sequences beyond the head {head_sequence}: {extra}")
    ids = [f["message_id"] for f in transcript]
    if len(ids) != len(set(ids)):
        problems.append("a message_id appears twice")
    return problems


def metric_totals(text: str, prefix: str = METRIC_PREFIX) -> dict[str, float]:
    """Sum Prometheus samples by series (name plus labels) for one prefix."""
    totals: dict[str, float] = {}
    for line in text.splitlines():
        if not line.startswith(prefix) or line.startswith("#"):
            continue
        series, _, value = line.rpartition(" ")
        if series.endswith("_created") or "_created{" in series:
            continue
        try:
            totals[series] = totals.get(series, 0.0) + float(value)
        except ValueError:
            continue
    return totals


def metric_deltas(before: dict[str, float], after: dict[str, float]) -> dict[str, float]:
    keys = sorted(set(before) | set(after))
    return {k: after.get(k, 0.0) - before.get(k, 0.0) for k in keys if after.get(k, 0.0) != before.get(k, 0.0)}


# Fault injection


@dataclass
class Target:
    name: str  # container or pod name
    pod: str  # the name Chat Service reports as its pod (container hostname or pod name)
    networks: list[str] = field(default_factory=list)
    # Compose DNS aliases per network (the service name "chat-service" among them). Reconnecting
    # without them would leave the gateway unable to resolve this replica after a partition.
    aliases: dict[str, list[str]] = field(default_factory=dict)


class ComposeFaults:
    """One chat-service container of this Compose project."""

    modes = ("pause", "partition", "kill", "stop")
    detects_by_lease = {"pause": True, "partition": True, "kill": True, "stop": False}

    def __init__(self, mode: str, runner=None) -> None:
        if mode not in self.modes:
            raise DemoFailure(f"--mode {mode} is not available with Docker Compose ({', '.join(self.modes)})")
        self.mode = mode
        self.run = runner or run_command

    def targets(self) -> list[Target]:
        out = []
        for container in self.run(["docker", "compose", "ps", "-q", "chat-service"]).split():
            info = json.loads(self.run(["docker", "inspect", container]))[0]
            networks = info["NetworkSettings"]["Networks"]
            aliases = {net: list(settings.get("Aliases") or []) for net, settings in networks.items()}
            out.append(Target(info["Name"].lstrip("/"), info["Config"]["Hostname"], list(networks), aliases))
        return out

    def inject_commands(self, target: Target) -> list[list[str]]:
        if self.mode == "pause":
            return [["docker", "pause", target.name]]
        if self.mode == "partition":
            return [["docker", "network", "disconnect", net, target.name] for net in target.networks]
        if self.mode == "kill":
            return [["docker", "kill", target.name]]
        return [["docker", "stop", target.name]]

    def heal_commands(self, target: Target) -> list[list[str]]:
        if self.mode == "pause":
            return [["docker", "unpause", target.name]]
        if self.mode == "partition":
            return [
                ["docker", "network", "connect", *[arg for a in target.aliases.get(net, []) for arg in ("--alias", a)],
                 net, target.name]
                for net in target.networks
            ]  # fmt: skip
        return [["docker", "start", target.name]]

    def metrics(self, target: Target) -> str:
        return self.run(["docker", "exec", target.name, "python", "-c", SCRAPE], check=False)


class KubernetesFaults:
    """One chat-service pod of a Kubernetes namespace."""

    modes = ("isolate", "kill", "stop")
    detects_by_lease = {"isolate": True, "kill": True, "stop": False}

    def __init__(self, mode: str, namespace: str, runner=None) -> None:
        if mode not in self.modes:
            raise DemoFailure(f"--mode {mode} is not available on Kubernetes ({', '.join(self.modes)})")
        self.mode = mode
        self.namespace = namespace
        self.run = runner or run_command

    def kubectl(self, *args: str) -> list[str]:
        return ["kubectl", "-n", self.namespace, *args]

    def targets(self) -> list[Target]:
        pods = json.loads(self.run(self.kubectl("get", "pods", "-l", "app.kubernetes.io/name=chat-service",
                                                "-o", "json")))["items"]  # fmt: skip
        return [Target(p["metadata"]["name"], p["metadata"]["name"]) for p in pods
                if p["status"].get("phase") == "Running"]  # fmt: skip

    def inject_commands(self, target: Target) -> list[list[str]]:
        if self.mode == "isolate":
            label = f"{ISOLATION_LABEL}=isolated"
            return [self.kubectl("apply", "-f", "-"), self.kubectl("label", "pod", target.name, label, "--overwrite")]
        if self.mode == "kill":
            return [self.kubectl("delete", "pod", target.name, "--grace-period=0", "--force", "--wait=false")]
        return [self.kubectl("delete", "pod", target.name, "--wait=false")]

    def heal_commands(self, target: Target) -> list[list[str]]:
        if self.mode == "isolate":
            return [self.kubectl("label", "pod", target.name, f"{ISOLATION_LABEL}-"),
                    self.kubectl("delete", "networkpolicy", ISOLATION_POLICY, "--ignore-not-found")]  # fmt: skip
        return []  # the Deployment replaces a deleted pod by itself

    def stdin_for(self, command: list[str]) -> str | None:
        return isolation_policy() if command[-2:] == ["-f", "-"] else None

    def metrics(self, target: Target) -> str:
        return self.run(self.kubectl("exec", target.name, "--", "python", "-c", SCRAPE), check=False)


def isolation_policy() -> str:
    """Deny all traffic to and from pods labelled engagehub.io/chaos=isolated. Needs a CNI that
    enforces NetworkPolicy (Calico, Cilium); kind's default kindnet does not."""
    return json.dumps({
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {"name": ISOLATION_POLICY},
        "spec": {"podSelector": {"matchLabels": {ISOLATION_LABEL: "isolated"}},
                 "policyTypes": ["Ingress", "Egress"], "ingress": [], "egress": []},
    })  # fmt: skip


SCRAPE = "import urllib.request as u;print(u.urlopen('http://127.0.0.1:8000/metrics', timeout=5).read().decode())"


def run_command(command: list[str], check: bool = True, stdin: str | None = None) -> str:
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, input=stdin, check=False)
    if check and result.returncode != 0:
        raise DemoFailure(f"{' '.join(command)} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def apply(faults, commands: list[list[str]], *, check: bool = True) -> None:
    for command in commands:
        stdin = faults.stdin_for(command) if hasattr(faults, "stdin_for") else None
        faults.run(command, check=check, stdin=stdin)
        print(f"    $ {' '.join(command)}", flush=True)


def queue_position(queue: dict, conversation_id: str) -> str | None:
    """Where the conversation sits in Alice's view of the queue: waiting, offers or assigned."""
    for group in ("assigned", "offers", "waiting"):
        if any(e.get("conversation_id") == conversation_id for e in queue.get(group, [])):
            return group
    return None


# Client


class Busy(Exception):
    def __init__(self, frame: dict) -> None:
        super().__init__(frame.get("message", "ownership_busy"))
        self.frame = frame


class LiveSocket:
    """The live-chat protocol (docs/chat-websocket-protocol.md), customer or agent side."""

    def __init__(self, url: str, token: str, conversation_id: str) -> None:
        self.url, self.token, self.conversation_id = url, token, conversation_id
        self.socket = None
        self.pod = ""
        self.inbox: list[dict] = []  # message and delivered frames, in arrival order

    async def open(self, kind: str = "connect", **fields) -> list[dict]:
        import websockets

        self.socket = await websockets.connect(self.url, open_timeout=5, close_timeout=2)
        await self.socket.send(json.dumps({"type": kind, "token": self.token, **fields}))
        first = await self.recv()
        if first["type"] == "error":
            await self.close()
            if first["code"] == "ownership_busy":
                raise Busy(first)
            raise DemoFailure(f"connection refused: {first}")
        self.pod = first["pod"]
        frames = []
        while True:
            frame = await self.recv()
            frames.append(frame)
            if frame["type"] == kind and frame.get("status") in ("synchronized", "incomplete"):
                return frames

    async def recv(self, timeout: float = 10.0) -> dict:  # noqa: ASYNC109
        frame = json.loads(await asyncio.wait_for(self.socket.recv(), timeout))
        if frame["type"] in ("message", "delivered"):
            self.inbox.append(frame)
        return frame

    async def until(self, predicate, timeout: float = 20.0) -> dict:  # noqa: ASYNC109
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DemoFailure("timed out waiting for a frame")
            frame = await self.recv(remaining)
            if predicate(frame):
                return frame

    async def say(self, text: str, client_message_id: str | None = None) -> dict:
        client_message_id = client_message_id or f"demo-{uuid.uuid4().hex[:16]}"
        await self.socket.send(json.dumps({"type": "message", "tenant_id": TENANT,
                                           "conversation_id": self.conversation_id,
                                           "client_message_id": client_message_id, "text": text}))  # fmt: skip
        return await self.until(lambda f: f["type"] in ("delivered", "error")
                                and f.get("client_message_id") == client_message_id)  # fmt: skip

    async def ack(self, sequence: int) -> dict:
        frame = {"type": "acknowledged", "tenant_id": TENANT, "conversation_id": self.conversation_id,
                 "sequence_number": sequence}  # fmt: skip
        await self.socket.send(json.dumps(frame))
        return await self.until(lambda f: f["type"] in ("acknowledged", "error"))

    async def wait_for_sequence(self, sequence: int, timeout: float = 20.0) -> None:  # noqa: ASYNC109
        if any(f["sequence_number"] >= sequence for f in self.inbox):
            return
        await self.until(lambda f: f["type"] == "message" and f["sequence_number"] >= sequence, timeout)

    async def close(self) -> None:
        if self.socket is not None:
            try:
                await self.socket.close()
            except Exception:  # noqa: BLE001 - the pod may be gone
                pass


async def open_on(url, token, conversation_id, *, avoid: str = "", want: str = "", kind="connect", attempts=20):
    """Open sockets through the gateway until one lands on the wanted pod (or not on ``avoid``)."""
    for _ in range(attempts):
        sock = LiveSocket(url, token, conversation_id)
        frames = await sock.open(kind)
        if (not want or sock.pod == want) and (not avoid or sock.pod != avoid):
            return sock, frames
        await sock.close()
        # The gateway resolves the replicas through DNS and caches the answer for a few seconds
        # (resolver valid=3s): spread the attempts so the round-robin moves to another replica.
        await asyncio.sleep(0.3)
    raise DemoFailure(f"the gateway never routed {'to ' + want if want else 'away from ' + avoid}")


# The demonstration


async def run(args) -> dict:
    import httpx

    faults = (ComposeFaults(args.mode) if args.platform == "compose"
              else KubernetesFaults(args.mode, args.namespace))  # fmt: skip
    ws_base = args.gateway.replace("http", "ws", 1)
    victim: Target | None = None
    injected = False
    customer = agent = stale = None
    try:
        async with httpx.AsyncClient(base_url=args.gateway, timeout=5) as http:

            async def login(email):
                response = await http.post("/api/auth/login", json={"tenant_id": TENANT, "email": email,
                                                                    "password": args.password})  # fmt: skip
                check(response.status_code == 200, f"logged in as {email}")
                return response.json()["access_token"]

            async def status(retries=10):
                for _ in range(retries):
                    try:
                        response = await http.get(f"/api/chat/live/{TENANT}/{conversation_id}/status",
                                                  headers=alice_headers)  # fmt: skip
                        if response.status_code == 200:
                            return response.json()
                    except httpx.HTTPError:
                        pass  # the gateway may have tried the unavailable instance
                    await asyncio.sleep(0.5)
                raise DemoFailure("recovery status unavailable")

            step(1, "The customer starts a conversation; a human agent takes it")
            targets = faults.targets()
            check(len(targets) >= 2, f"{len(targets)} chat-service instances: {', '.join(t.name for t in targets)}")
            dana, alice = await login(args.customer_email), await login(args.agent_email)
            alice_headers = {"Authorization": f"Bearer {alice}"}
            created = await http.post("/api/chat/conversations", json={},
                                      headers={"Authorization": f"Bearer {dana}"})  # fmt: skip
            check(created.status_code == 201, f"conversation {created.json().get('conversation_id')}")
            conversation_id = created.json()["conversation_id"]
            customer_url = f"{ws_base}/ws/customer/{TENANT}/{conversation_id}"
            agent_url = f"{ws_base}/ws/agent/{TENANT}/{conversation_id}"
            await http.put("/api/human/agents/me/status", json={"status": "available"}, headers=alice_headers)
            customer = LiveSocket(customer_url, dana, conversation_id)
            await customer.open()
            victim = next((t for t in targets if t.pod == customer.pod), None)
            check(victim is not None, f"customer connected to {customer.pod}")
            await customer.say(HANDOFF_PHRASE)
            where = None
            for _ in range(60):
                queue = (await http.get("/api/human/queue", headers=alice_headers)).json()
                where = queue_position(queue, conversation_id)
                if where:
                    break
                await asyncio.sleep(0.5)
            check(where is not None, f"the conversation reached the human-agent queue ({where})")
            if where != "assigned":
                accepted = await http.post(f"/api/human/queue/{conversation_id}/accept", headers=alice_headers)
                check(accepted.status_code == 200, "Alice accepted the conversation")
            agent, _ = await open_on(agent_url, alice, conversation_id, avoid=victim.pod)
            check(agent.pod != victim.pod, f"Alice connected through a different instance ({agent.pod})")

            step(2, "Messages are exchanged; the customer acknowledges only some")
            exchanged = [
                ("customer", "Order 1001 still has not arrived."),
                ("agent", "Sorry about that, checking now."),
                ("customer", "Thank you."),
                ("agent", "It left the warehouse yesterday."),
            ]
            for who, text in exchanged:
                for _ in range(20):  # the assignment may take a moment to reach the session
                    reply = await (customer if who == "customer" else agent).say(text)
                    if reply["type"] == "delivered":
                        break
                    await asyncio.sleep(0.5)
                check(reply["type"] == "delivered", f"{who}: {text!r} committed as {reply.get('sequence_number')}")
            await customer.wait_for_sequence(reply["sequence_number"])
            # Acknowledge up to Alice's first answer only: later messages were delivered but are
            # not confirmed, so the replay must send them again.
            acked = next(f["sequence_number"] for f in customer.inbox
                         if f["type"] == "message" and f.get("text") == exchanged[1][1])  # fmt: skip
            check((await customer.ack(acked))["type"] == "acknowledged", f"customer acknowledged up to {acked}")
            before = await status()
            check(before["owner"]["pod"] == victim.pod, f"{victim.pod} owns the conversation, "
                  f"generation {before['owner']['generation']}")  # fmt: skip
            survivors = [t for t in targets if t.pod != victim.pod]  # the victim's counters may be lost
            metrics_before = sum_metrics(faults, survivors)

            step(3, f"The owning instance becomes unavailable ({args.platform}, mode {args.mode})")
            apply(faults, faults.inject_commands(victim))
            injected = True
            failed_at = time.monotonic()
            if args.mode == "pause":
                # A paused container keeps its TCP connections. Keep the old socket (unused) to show,
                # once the instance resumes, that it can no longer write: it has been fenced.
                stale = customer
            else:
                await customer.close()  # its pod no longer answers: the client drops the socket

            step(4, "Alice keeps writing while the customer is cut off")
            during = [await agent.say(f"While you were away ({n}).") for n in (1, 2)]
            check(all(f["type"] == "delivered" for f in during),
                  f"committed {[f['sequence_number'] for f in during]} through {agent.pod}")  # fmt: skip

            step(5, "The customer reconnects; a healthy instance detects the failure and claims the session")
            busy = 0
            new = None
            while time.monotonic() - failed_at < args.recovery_timeout:
                try:
                    new = LiveSocket(customer_url, dana, conversation_id)
                    replay = await new.open("connect")
                    break
                except Busy as exc:
                    busy += 1
                    print(f"    busy: {exc.frame['owner_pod']} still holds the lease, retry in "
                          f"{exc.frame['retry_after_ms']} ms", flush=True)  # fmt: skip
                    await asyncio.sleep(exc.frame["retry_after_ms"] / 1000 + 0.2)
                except (OSError, TimeoutError) as exc:
                    print(f"    reconnect attempt failed ({type(exc).__name__}); retrying", flush=True)
                    await asyncio.sleep(1)
                new = None
            check(new is not None, f"reconnected within {args.recovery_timeout} s")
            recovered_s = time.monotonic() - failed_at
            customer_frames = customer.inbox
            customer = new
            after = await status()
            check(customer.pod != victim.pod and after["owner"]["pod"] == customer.pod,
                  f"{customer.pod} claimed the session")  # fmt: skip
            check(after["owner"]["generation"] > before["owner"]["generation"],
                  f"owner generation {before['owner']['generation']} -> {after['owner']['generation']}")  # fmt: skip
            reason = after["handover"].get("reason", "")
            expected = "lease_expired" if faults.detects_by_lease[args.mode] else "released"
            why = "its lease was not renewed" if expected == "lease_expired" else "the owner released it"
            check(reason == expected, f"handover reason {reason}: {why}")
            # The new owner records completion after it has sent the replay: a read right after the
            # claim can still see handover_started, so give it a few seconds.
            for _ in range(20):
                if after["state"] in ("handover_completed", "active"):
                    break
                await asyncio.sleep(0.5)
                after = await status()
            check(after["state"] in ("handover_completed", "active"), f"state {after['state']}")

            step(6, "Messages after the last acknowledged sequence are replayed")
            replayed = [f for f in replay if f["type"] == "message"]
            check([f["sequence_number"] for f in replayed] == list(range(acked + 1, acked + 1 + len(replayed)))
                  and replayed and replayed[-1]["sequence_number"] >= during[-1]["sequence_number"],
                  f"replayed {[f['sequence_number'] for f in replayed]} after {acked}")  # fmt: skip

            step(7, "Messages appear in the correct order")
            transcript, dropped = merge_transcript(customer_frames + customer.inbox)
            head = after["head_sequence"]
            problems = transcript_problems(transcript, head)
            check(not problems, f"sequences 1..{head} in order" + (f": {problems}" if problems else ""))

            step(8, "No message is duplicated")
            check(len({f["message_id"] for f in replayed}) == len(replayed), "the replay sent each message once")
            print(f"    {dropped} message(s) delivered before the failure but not acknowledged were sent again "
                  "and dropped by sequence number (at-least-once delivery)", flush=True)  # fmt: skip
            first_retry_id = f"demo-retry-{uuid.uuid4().hex[:8]}"
            first = await customer.say("Is it still on its way?", client_message_id=first_retry_id)
            again = await customer.say("Is it still on its way?", client_message_id=first_retry_id)
            check(again.get("duplicate") is True and again["sequence_number"] == first["sequence_number"],
                  f"a resent client_message_id returns sequence {first['sequence_number']} again")  # fmt: skip

            step(9, "The conversation continues normally")
            answer = await agent.say("Yes, it arrives tomorrow.")
            await customer.wait_for_sequence(answer["sequence_number"])
            final = await status()
            transcript, _ = merge_transcript(customer_frames + customer.inbox)
            problems = transcript_problems(transcript, final["head_sequence"])
            check(not problems, f"customer holds 1..{final['head_sequence']} exactly once" +
                  (f": {problems}" if problems else ""))  # fmt: skip
            await customer.ack(final["head_sequence"])

        step("heal", f"Restore {victim.name}")
        apply(faults, faults.heal_commands(victim))
        injected = False
        await asyncio.sleep(args.settle_seconds)
        fencing = None
        if stale is not None:
            step("fence", "The resumed instance cannot write for the conversation it lost")
            fencing = await write_through_stale(stale, conversation_id)
            check(fencing["refused"], f"{victim.pod} refused the write: error {fencing['error_codes']}, "
                  f"close code {fencing['close_code']}")  # fmt: skip
            async with httpx.AsyncClient(base_url=args.gateway, timeout=5) as http:  # the run's client is closed
                response = await http.get(f"/api/chat/live/{TENANT}/{conversation_id}/status", headers=alice_headers)
                after = response.json()
            check(after["head_sequence"] == final["head_sequence"] and after["owner"]["pod"] == final["owner"]["pod"],
                  f"nothing was committed through the old owner (head still {after['head_sequence']}, "
                  f"owner still {after['owner']['pod']} generation {after['owner']['generation']})")  # fmt: skip
        metrics_after = sum_metrics(faults, survivors)
        report = {
            "conversation_id": conversation_id,
            "platform": args.platform,
            "mode": args.mode,
            "failed_instance": victim.pod,
            "new_owner": final["owner"]["pod"],
            "owner_generation": final["owner"]["generation"],
            "handover_reason": reason,
            "busy_responses_before_claim": busy,
            "client_observed_recovery_seconds": round(recovered_s, 1),
            "acknowledged_before_failure": acked,
            "replayed_sequences": [f["sequence_number"] for f in replayed],
            "resent_and_dropped_by_client": dropped,
            "head_sequence": final["head_sequence"],
            "missing_sequences": [],
            "duplicate_messages_shown": 0,
            "handover_history": final["handover_history"],
            "old_owner_fencing": fencing,
            "metric_deltas": metric_deltas(metrics_before, metrics_after),
        }
        print_report(report)
        return report
    finally:
        for sock in (customer, agent, stale):
            if sock is not None:
                await sock.close()
        if injected and victim is not None:
            apply(faults, faults.heal_commands(victim), check=False)


async def write_through_stale(stale: LiveSocket, conversation_id: str) -> dict:
    """Send one message on the connection to the old owner; collect its answer and close code.

    Refused means the server closed with 4409 (superseded) or answered stale_owner/superseded."""
    import websockets

    codes: list[str] = []
    close_code = None
    try:
        await stale.socket.send(json.dumps({"type": "message", "tenant_id": TENANT, "conversation_id": conversation_id,
                                            "client_message_id": f"stale-{uuid.uuid4().hex[:12]}",
                                            "text": "sent through the old owner"}))  # fmt: skip
        while True:
            frame = json.loads(await asyncio.wait_for(stale.socket.recv(), 10))
            if frame.get("type") == "error":
                codes.append(frame.get("code", ""))
            if frame.get("type") == "delivered":
                break  # a commit through the old owner: not refused
    except websockets.ConnectionClosed as exc:
        close_code = exc.rcvd.code if exc.rcvd else None
    except TimeoutError:
        pass
    refused = close_code == 4409 or any(c in ("stale_owner", "superseded") for c in codes)
    return {"refused": refused, "error_codes": codes, "close_code": close_code}


def sum_metrics(faults, targets: list[Target]) -> dict[str, float]:
    totals: dict[str, float] = {}
    for target in targets:
        for series, value in metric_totals(faults.metrics(target)).items():
            totals[series] = totals.get(series, 0.0) + value
    return totals


REPORT_FIELDS = (
    "failed_instance",
    "new_owner",
    "owner_generation",
    "handover_reason",
    "busy_responses_before_claim",
    "client_observed_recovery_seconds",
    "acknowledged_before_failure",
    "replayed_sequences",
    "resent_and_dropped_by_client",
    "head_sequence",
    "missing_sequences",
    "duplicate_messages_shown",
)


def print_report(report: dict) -> None:
    print("\nRecovery status")
    for key in REPORT_FIELDS:
        print(f"  {key:34} {report[key]}")
    print("Failure and recovery metrics (change during the run, instances that stayed up)")
    for series, value in report["metric_deltas"].items():
        print(f"  {series:90} {value:+g}")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--platform", choices=["compose", "kubernetes"], default="compose")
    parser.add_argument("--mode", default=None,
                        help="compose: pause (default), partition, kill, stop; "
                             "kubernetes: kill (default), isolate, stop")  # fmt: skip
    parser.add_argument("--namespace", default="engagehub")
    parser.add_argument("--gateway", default="http://localhost:18080")
    parser.add_argument("--customer-email", default="dana@acme.example")
    parser.add_argument("--agent-email", default="alice@acme.example")
    parser.add_argument("--password", default="engagehub-demo")
    parser.add_argument("--recovery-timeout", type=float, default=90.0)
    parser.add_argument("--settle-seconds", type=float, default=3.0)
    args = parser.parse_args(argv)
    args.mode = args.mode or ("pause" if args.platform == "compose" else "kill")
    return args


def main(argv=None) -> int:
    try:
        report = asyncio.run(run(parse_args(argv)))
    except (DemoFailure, subprocess.CalledProcessError) as exc:
        print(f"\nFAILED: {exc}", file=sys.stderr)
        return 1
    print(f"\nAll steps passed: {json.dumps({k: v for k, v in report.items() if k != 'metric_deltas'})}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
