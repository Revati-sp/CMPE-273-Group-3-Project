#!/usr/bin/env python3
"""The human-agent routing rules on a running stack, end to end (gateway, WebSockets, Kafka).

    docker compose up -d --build
    pip install -r scripts/requirements.txt
    python scripts/demo_support_flow.py

Each step is checked; the script stops with a non-zero exit at the first failure:

  1. Alice, then Bob, sign in and set themselves Available; the queue is empty.
  2. Customer One asks an unsupported question ("What is the weather today?"): the virtual agent
     answers with the transfer sentence and the conversation enters the human queue.
  3. It is offered to Alice (she came online first); she accepts and becomes Busy.
  4. Customer One and Alice chat live, both ways, over the existing WebSockets.
  5. Customer Two asks for a human: the conversation is offered to Bob, who accepts (Busy).
  6. Dana asks an unsupported question while both agents are Busy: it waits in the queue and
     Dana is told her position.
  7. Alice resolves her conversation: she becomes Available and Dana's conversation is offered
     to her.
  8. The supervisor's /api/supervisor/metrics summary is printed.

Afterwards every conversation the demo opened is resolved and both agents are set Unavailable.
The script needs Alice and Bob to have no conversation open when it starts.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "chaos"))
from live_chat_failover import DemoFailure, LiveSocket, check, step  # noqa: E402

TENANT = "acme"
TRANSFER = "I’m transferring your conversation to a human support agent."


async def run(args) -> dict:
    import httpx

    ws_base = args.gateway.replace("http", "ws", 1)
    sockets: list[LiveSocket] = []
    opened: list[str] = []
    async with httpx.AsyncClient(base_url=args.gateway, timeout=10) as http:

        async def login(email: str) -> dict:
            response = await http.post(
                "/api/auth/login", json={"tenant_id": TENANT, "email": email, "password": args.password}
            )
            check(response.status_code == 200, f"signed in as {email}")
            return {"Authorization": f"Bearer {response.json()['access_token']}"}

        async def supervisor(path: str) -> dict:
            response = await http.get(f"/api/supervisor/{path}", headers=boss)
            check(response.status_code == 200, f"GET /api/supervisor/{path}")
            return response.json()

        async def agent_status(name: str) -> str:
            agents = (await supervisor("human-agents"))["agents"]
            return next(a["status"] for a in agents if a["name"].split()[0] == name)

        async def queue_entry(conversation_id: str, *, until, timeout: float = 30.0) -> dict:
            for _ in range(int(timeout / 0.5)):
                entries = {e["conversation_id"]: e for e in (await supervisor("queue"))["entries"]}
                if conversation_id in entries and until(entries[conversation_id]):
                    return entries[conversation_id]
                await asyncio.sleep(0.5)
            raise DemoFailure(f"queue entry for {conversation_id} never reached the expected state")

        async def start(headers: dict, text: str, expect: str) -> tuple[str, LiveSocket]:
            created = await http.post("/api/chat/conversations", json={}, headers=headers)
            check(created.status_code == 201, f"conversation {created.json()['conversation_id']}")
            conversation_id = created.json()["conversation_id"]
            opened.append(conversation_id)
            token = headers["Authorization"].split()[1]
            socket = LiveSocket(f"{ws_base}/ws/customer/{TENANT}/{conversation_id}", token, conversation_id)
            await socket.open()
            sockets.append(socket)
            await socket.say(text)
            reply = await socket.until(lambda f: f["type"] == "message" and expect in f.get("text", ""), timeout=30)
            check(True, f"{reply.get('sender_name') or reply.get('sender_type')}: {reply['text']!r}")
            return conversation_id, socket

        async def heartbeat(headers_list: list[dict]) -> None:
            while True:  # what an open dashboard does: keeps the agents online
                for headers in headers_list:
                    await http.get("/api/human/agents/me", headers=headers)
                await asyncio.sleep(10)

        alice, bob, boss = await login(args.alice), await login(args.bob), await login(args.supervisor)
        one, two, dana = (
            await login(args.customer_one),
            await login(args.customer_two),
            await login(args.customer_three),
        )
        beating = asyncio.create_task(heartbeat([alice, bob]))
        try:
            step(1, "Alice, then Bob, sign in and set themselves Available")
            for name, headers in (("Alice", alice), ("Bob", bob)):
                response = await http.put("/api/human/agents/me/status", json={"status": "available"}, headers=headers)
                check(response.status_code == 200, f"{name} is Available")
                await asyncio.sleep(0.2)  # Alice comes online first
            queue = (await supervisor("queue"))["summary"]
            check(queue["empty"], "the human queue is empty")

            step(2, "Customer One asks something no virtual agent supports")
            first, customer_one = await start(one, "What is the weather today?", TRANSFER)
            offered = await queue_entry(first, until=lambda e: e["status"] == "offered")
            check(offered["reason"].startswith("unsupported_request"), f"escalation reason {offered['reason']}")

            step(3, "It is offered to Alice, who came online first; she accepts and becomes Busy")
            check(offered["offered_to_name"].startswith("Alice"), f"offered to {offered['offered_to_name']}")
            accepted = await http.post(f"/api/human/queue/{first}/accept", headers=alice)
            check(accepted.status_code == 200, "Alice accepted")
            check(await agent_status("Alice") == "busy", "Alice is Busy")

            step(4, "Customer One and Alice chat live")
            alice_token = alice["Authorization"].split()[1]
            alice_socket = LiveSocket(f"{ws_base}/ws/agent/{TENANT}/{first}", alice_token, first)
            await alice_socket.open("connect")
            sockets.append(alice_socket)
            sent = await alice_socket.say("Hi, this is Alice. I can help with that.")
            check(sent["type"] == "delivered", f"Alice's message committed as {sent['sequence_number']}")
            got = await customer_one.until(lambda f: f["type"] == "message" and "this is Alice" in f.get("text", ""))
            check(got["sender_type"] == "human_agent", f"Customer One received it (sequence {got['sequence_number']})")
            reply = await customer_one.say("Thanks! Will it rain?")
            back = await alice_socket.until(
                lambda f: f["type"] == "message" and f.get("text") == "Thanks! Will it rain?"
            )
            check(
                back["sequence_number"] == reply["sequence_number"],
                f"Alice received it (sequence {back['sequence_number']})",
            )

            step(5, "Customer Two asks for a human: Bob gets it")
            second, _ = await start(two, "I want to speak to a human.", TRANSFER)
            entry = await queue_entry(second, until=lambda e: e["status"] == "offered")
            check(entry["offered_to_name"].startswith("Bob"), f"offered to {entry['offered_to_name']}")
            check(
                (await http.post(f"/api/human/queue/{second}/accept", headers=bob)).status_code == 200, "Bob accepted"
            )
            check(await agent_status("Bob") == "busy", "Bob is Busy")

            step(6, "Both agents are Busy: Dana's conversation waits in the queue")
            third, dana_socket = await start(dana, "What is the weather today?", TRANSFER)
            waiting = await queue_entry(third, until=lambda e: e["status"] == "waiting")
            check(waiting["position"] == 1, "Dana is first in the queue")
            told = await dana_socket.until(lambda f: f["type"] == "message" and "in line" in f.get("text", ""))
            check(True, f"Dana is told: {told['text']!r}")

            step(7, "Alice resolves: she becomes Available and Dana is offered to her")
            check((await http.post(f"/api/human/conversations/{first}/resolve", headers=alice)).status_code == 200,
                  "Alice resolved Customer One's conversation")  # fmt: skip
            entry = await queue_entry(third, until=lambda e: e["status"] == "offered")
            check(
                entry["offered_to_name"].startswith("Alice"),
                f"Dana's conversation offered to {entry['offered_to_name']}",
            )
            check(await agent_status("Alice") == "available", "Alice is Available (with a new offer to accept)")

            step(8, "The supervisor's summary")
            metrics = await supervisor("metrics")
            print(json.dumps({k: metrics[k] for k in ("human_agents", "queue", "virtual_agents")}, indent=2))
            return {"conversations": opened, "metrics": metrics}
        finally:
            beating.cancel()
            for socket in sockets:
                await socket.close()
            await cleanup(http, alice, bob, opened)


async def cleanup(http, alice: dict, bob: dict, conversations: list[str]) -> None:
    """Resolve what the demo opened and set both agents Unavailable."""
    for _ in range(3):
        for headers in (alice, bob):
            queue = (await http.get("/api/human/queue", headers=headers)).json()
            for entry in queue.get("offers", []):
                if entry["conversation_id"] in conversations:
                    await http.post(f"/api/human/queue/{entry['conversation_id']}/accept", headers=headers)
            queue = (await http.get("/api/human/queue", headers=headers)).json()
            for entry in queue.get("assigned", []):
                if entry["conversation_id"] in conversations:
                    await http.post(f"/api/human/conversations/{entry['conversation_id']}/resolve", headers=headers)
    for headers in (alice, bob):
        await http.put("/api/human/agents/me/status", json={"status": "unavailable"}, headers=headers)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--gateway", default="http://localhost:18080")
    parser.add_argument("--password", default="engagehub-demo")
    parser.add_argument("--alice", default="alice@acme.example")
    parser.add_argument("--bob", default="bob@acme.example")
    parser.add_argument("--supervisor", default="supervisor@acme.example")
    parser.add_argument("--customer-one", default="customer1@acme.example")
    parser.add_argument("--customer-two", default="customer2@acme.example")
    parser.add_argument("--customer-three", default="dana@acme.example")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    try:
        asyncio.run(run(parse_args(argv)))
    except DemoFailure as exc:
        print(f"\nFAILED: {exc}", flush=True)
        return 1
    print("\nAll steps passed.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
