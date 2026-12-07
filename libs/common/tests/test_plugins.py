"""The pluggable seams: loading a company's adapter by name, token verification, AI model, webhooks."""

import json
import textwrap
from types import SimpleNamespace

import httpx
import pytest
from engagehub_common.auth import (
    ChainVerifier,
    IntrospectionVerifier,
    SharedSecretVerifier,
    TokenError,
    authenticate,
    build_verifier,
    issue_token,
)
from engagehub_common.llm import get_llm_provider
from engagehub_common.messaging.consumer import NonRetryableError
from engagehub_common.plugins import build, load_object
from engagehub_common.webhooks import EVENT_ID_HEADER, SIGNATURE_HEADER, post_signed, verify

SECRET = "test-secret-test-secret-test-secret-123"


@pytest.fixture
def company_package(tmp_path, monkeypatch):
    """An installable-looking module a company would ship with its own adapters."""
    (tmp_path / "acme_adapters.py").write_text(
        textwrap.dedent("""
        from engagehub_common.auth import Principal, TokenError
        from engagehub_common.llm import Classification

        class Model:
            async def classify(self, text):
                return Classification(intent="order", confidence=0.99, sentiment=0.0)
            async def summarize(self, transcript):
                return "summary from the company model"

        class NotAModel:
            pass

        class StaticVerifier:
            def __init__(self, settings):
                self.settings = settings
            async def verify(self, token):
                if token != "acme-sso-token":
                    raise TokenError("unknown")
                return Principal(subject="u-7", tenant_id="acme", role="customer", customer_id="u-7")
    """)
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    yield "acme_adapters"


def settings(**overrides):
    base = {
        "jwt_secret": SECRET, "jwt_algorithm": "HS256", "auth_provider": "", "auth_introspection_url": "",
        "auth_introspection_client_id": "", "auth_introspection_client_secret": "", "auth_tenant_claim": "tenant_id",
        "auth_role_claim": "role", "auth_cache_seconds": 30,
    }  # fmt: skip
    return SimpleNamespace(**{**base, **overrides})


def test_objects_are_loaded_by_module_and_name(company_package):
    assert load_object(f"{company_package}:Model").__name__ == "Model"
    assert build(f"{company_package}:StaticVerifier", settings=1).settings == 1
    with pytest.raises(ValueError):
        load_object("no-colon")


async def test_a_company_ai_model_replaces_the_rules(company_package):
    model = get_llm_provider(f"{company_package}:Model")
    assert (await model.classify("anything")).intent == "order"
    assert get_llm_provider("rules").__class__.__name__ == "RuleBasedProvider"
    with pytest.raises(TypeError, match="LLMProvider"):
        get_llm_provider(f"{company_package}:NotAModel")
    with pytest.raises(ValueError):
        get_llm_provider("gpt-unknown")


async def test_engagehub_tokens_need_no_provider():
    verifier = build_verifier(settings())
    assert isinstance(verifier, SharedSecretVerifier)
    token = issue_token(SECRET, subject="cust-1", tenant_id="acme", role="customer")
    assert (await verifier.verify(token)).tenant_id == "acme"


async def test_a_company_verifier_is_chained_after_engagehub_tokens(company_package):
    verifier = build_verifier(settings(auth_provider=f"{company_package}:StaticVerifier"))
    assert isinstance(verifier, ChainVerifier)
    assert (await verifier.verify("acme-sso-token")).subject == "u-7"
    engagehub = issue_token(SECRET, subject="agent-acme-alice", tenant_id="acme", role="agent")
    assert (await verifier.verify(engagehub)).role == "agent"  # internal tokens keep working
    with pytest.raises(TokenError):
        await verifier.verify("forged")


async def test_introspection_maps_claims_caches_and_rejects_inactive_tokens():
    calls = []

    def idp(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        token = dict(httpx.QueryParams(request.content.decode()))["token"]
        if token == "good":
            return httpx.Response(200, json={"active": True, "sub": "emp-9", "org": "acme", "scope_role": "agent",
                                             "name": "Pat", "exp": 4_000_000_000})  # fmt: skip
        return httpx.Response(200, json={"active": False})

    config = settings(
        auth_provider="introspection", auth_introspection_url="https://idp.example/introspect",
        auth_introspection_client_id="engagehub", auth_introspection_client_secret="s3cret",
        auth_tenant_claim="org", auth_role_claim="scope_role",
    )  # fmt: skip
    verifier = IntrospectionVerifier(config, http=httpx.AsyncClient(transport=httpx.MockTransport(idp)))
    principal = await verifier.verify("good")
    assert (principal.subject, principal.tenant_id, principal.role, principal.name) == ("emp-9", "acme", "agent", "Pat")
    await verifier.verify("good")
    assert len(calls) == 1  # cached
    assert calls[0].headers["authorization"].startswith("Basic ")
    with pytest.raises(TokenError, match="not active"):
        await verifier.verify("revoked")


async def test_http_routes_and_sockets_share_one_verifier(company_package):
    app = SimpleNamespace(state=SimpleNamespace(settings=settings(auth_provider=f"{company_package}:StaticVerifier")))
    assert (await authenticate(app, "acme-sso-token")).subject == "u-7"
    assert app.state.token_verifier is not None  # built once per app


async def test_webhooks_are_signed_and_classify_failures():
    received = []

    def receiver(request: httpx.Request) -> httpx.Response:
        received.append(request)
        return httpx.Response({"ok": 200, "busy": 503, "bad": 400}[json.loads(request.content)["mode"]])

    http = httpx.AsyncClient(transport=httpx.MockTransport(receiver))
    await post_signed(http, "https://hooks.example/x", "hook-secret", "evt-1", {"mode": "ok"})
    request = received[0]
    assert request.headers[EVENT_ID_HEADER] == "evt-1"
    assert verify("hook-secret", request.content, request.headers[SIGNATURE_HEADER])
    assert not verify("other-secret", request.content, request.headers[SIGNATURE_HEADER])
    with pytest.raises(ConnectionError):
        await post_signed(http, "https://hooks.example/x", "hook-secret", "evt-2", {"mode": "busy"})
    with pytest.raises(NonRetryableError):
        await post_signed(http, "https://hooks.example/x", "hook-secret", "evt-3", {"mode": "bad"})
