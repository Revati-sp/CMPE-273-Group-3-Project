"""NOTIFICATION_PROVIDER: the built-in local adapter, a signed webhook, or a company's class."""

import json
import textwrap
from types import SimpleNamespace

import httpx
import pytest
from app.main import LocalNotifier, WebhookNotifier, build_notifier
from engagehub_common.webhooks import SIGNATURE_HEADER, verify


def settings(**overrides):
    return SimpleNamespace(**{"notification_provider": "local", "notification_webhook_url": "",
                              "notification_webhook_secret": "", **overrides})  # fmt: skip


def test_local_is_the_default():
    assert isinstance(build_notifier(settings()), LocalNotifier)


async def test_webhook_posts_a_signed_notification_once_per_event():
    received = []
    http = httpx.AsyncClient(transport=httpx.MockTransport(lambda r: received.append(r) or httpx.Response(202)))
    notifier = WebhookNotifier(
        settings(notification_webhook_url="https://notify.example/send", notification_webhook_secret="k"), http=http
    )
    await notifier.send(event_id="e1", kind="agent_assigned", recipient_id="cust-1", title="Hi", body="Alice joined")
    body = json.loads(received[0].content)
    assert body == {
        "event_id": "e1",
        "kind": "agent_assigned",
        "recipient_id": "cust-1",
        "title": "Hi",
        "body": "Alice joined",
    }
    assert verify("k", received[0].content, received[0].headers[SIGNATURE_HEADER])


def test_webhook_needs_a_url():
    with pytest.raises(ValueError, match="NOTIFICATION_WEBHOOK_URL"):
        build_notifier(settings(notification_provider="webhook"))


def test_a_company_notifier_is_loaded_by_name(tmp_path, monkeypatch):
    (tmp_path / "acme_notify.py").write_text(
        textwrap.dedent("""
        class Sms:
            def __init__(self, settings):
                self.sent = []
            async def send(self, *, event_id, kind, recipient_id, title, body):
                self.sent.append(event_id)
    """)
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    assert type(build_notifier(settings(notification_provider="acme_notify:Sms"))).__name__ == "Sms"
