"""HUMAN_HANDOFF_PROVIDER=webhook: each handoff is also forwarded, signed, to an external helpdesk."""

import json

import httpx
from app.handoff_forwarding import NoForwarding, WebhookHandoffForwarder, build_forwarder
from engagehub_common.webhooks import EVENT_ID_HEADER, SIGNATURE_HEADER, verify

pytest_plugins = ("tests.test_queue",)

from tests.test_queue import handoff, queue, wait_for  # noqa: E402


class Settings:
    human_handoff_provider = "webhook"
    human_handoff_webhook_url = "https://helpdesk.example/hooks/engagehub"
    human_handoff_webhook_secret = "hook-secret"


def test_builtin_forwards_nothing():
    class Builtin:
        human_handoff_provider = "builtin"

    assert isinstance(build_forwarder(Builtin()), NoForwarding)


def test_handoffs_are_queued_and_forwarded_with_a_signature_and_retried_safely(client):
    received, answers = [], iter([503, 200, 200])

    def helpdesk(request):
        received.append(request)
        return httpx.Response(next(answers))

    queue_service = client.app.state.queue
    queue_service.forwarder = WebhookHandoffForwarder(
        Settings(), http=httpx.AsyncClient(transport=httpx.MockTransport(helpdesk))
    )
    handoff(client, intent="unknown", reason="unsupported_request", summary="Asked about the weather.")
    wait_for(lambda: len(received) >= 2)  # the first attempt got 503: the consumer retried
    wait_for(lambda: queue(client)["waiting"])
    assert len(queue(client)["waiting"]) == 1  # stored once despite the retry
    body = json.loads(received[-1].content)
    assert body["event_type"] == "conversation.escalated" and body["reason"] == "unsupported_request"
    assert body["conversation_id"] == "c1" and body["tenant_id"] == "acme" and body["idempotency_key"]
    assert received[0].headers[EVENT_ID_HEADER] == received[-1].headers[EVENT_ID_HEADER]  # same ID on retry
    assert verify("hook-secret", received[-1].content, received[-1].headers[SIGNATURE_HEADER])
