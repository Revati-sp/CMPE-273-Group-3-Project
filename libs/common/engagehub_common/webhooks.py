"""Signed webhooks: how EngageHub hands work to a company's own systems.

The body is JSON. ``X-EngageHub-Signature: sha256=<hex>`` is an HMAC-SHA256 of the exact body
with the shared secret, so the receiver can check it came from EngageHub.
``X-EngageHub-Event-Id`` is stable across retries: the receiver uses it to drop duplicates
(delivery is at least once).

A network error, timeout, HTTP 429 or 5xx raises ``ConnectionError`` (the Kafka consumer retries
and then dead-letters); any other non-2xx answer raises ``NonRetryableError`` (dead-lettered at
once: retrying cannot help).
"""

from __future__ import annotations

import hashlib
import hmac
import json

import httpx

from engagehub_common.messaging.consumer import NonRetryableError

SIGNATURE_HEADER = "X-EngageHub-Signature"
EVENT_ID_HEADER = "X-EngageHub-Event-Id"


def sign(secret: str, body: bytes) -> str:
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def verify(secret: str, body: bytes, signature: str) -> bool:
    """For receivers (and tests): constant-time check of a signature header."""
    return hmac.compare_digest(sign(secret, body), signature)


async def post_signed(http: httpx.AsyncClient, url: str, secret: str, event_id: str, payload: dict) -> None:
    body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
    headers = {"Content-Type": "application/json", EVENT_ID_HEADER: event_id}
    if secret:
        headers[SIGNATURE_HEADER] = sign(secret, body)
    try:
        response = await http.post(url, content=body, headers=headers)
    except httpx.HTTPError as exc:
        raise ConnectionError(f"webhook unreachable: {type(exc).__name__}") from exc
    if response.status_code == 429 or response.status_code >= 500:
        raise ConnectionError(f"webhook answered HTTP {response.status_code}")
    if response.status_code >= 300:
        raise NonRetryableError(f"webhook refused the event: HTTP {response.status_code}")
