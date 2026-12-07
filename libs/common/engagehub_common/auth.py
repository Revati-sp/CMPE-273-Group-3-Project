"""JWT verification and tenant-scoped authorization.

The tenant always comes from the signed token, never from client-supplied
input, so a caller cannot widen their scope by changing a URL or body.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Protocol

import jwt
from fastapi import Depends, HTTPException, Request, status

ROLE_CUSTOMER = "customer"
ROLE_AGENT = "agent"
ROLE_ADMIN = "admin"
ROLE_SERVICE = "service"


@dataclass(frozen=True)
class Principal:
    subject: str
    tenant_id: str
    role: str
    name: str = ""
    customer_id: str | None = None

    @property
    def is_staff(self) -> bool:
        return self.role in (ROLE_AGENT, ROLE_ADMIN, ROLE_SERVICE)


class TokenError(Exception):
    pass


def issue_token(
    secret: str,
    *,
    subject: str,
    tenant_id: str,
    role: str,
    name: str = "",
    customer_id: str | None = None,
    ttl_seconds: int = 3600,
    algorithm: str = "HS256",
) -> str:
    now = int(time.time())
    claims = {
        "sub": subject,
        "tenant_id": tenant_id,
        "role": role,
        "name": name,
        "iat": now,
        "exp": now + ttl_seconds,
    }
    if customer_id:
        claims["customer_id"] = customer_id
    return jwt.encode(claims, secret, algorithm=algorithm)


def service_token(secret: str, service: str, tenant_id: str, customer_id: str | None = None) -> str:
    """Short-lived token a service uses to call a peer on behalf of one tenant."""
    return issue_token(
        secret,
        subject=f"service:{service}",
        tenant_id=tenant_id,
        role=ROLE_SERVICE,
        name=service,
        customer_id=customer_id,
        ttl_seconds=120,
    )


def verify_token(secret: str, token: str, algorithm: str = "HS256") -> Principal:
    try:
        claims = jwt.decode(
            token, secret, algorithms=[algorithm], options={"require": ["exp", "sub", "tenant_id", "role"]}
        )
    except jwt.PyJWTError as exc:
        raise TokenError(str(exc)) from exc
    return Principal(
        subject=claims["sub"],
        tenant_id=claims["tenant_id"],
        role=claims["role"],
        name=claims.get("name", ""),
        customer_id=claims.get("customer_id"),
    )


# Pluggable token verification ----------------------------------------------------------------
#
# EngageHub's own tokens (issued by auth-service, and service-to-service tokens) are HS256 with
# JWT_SECRET and are always accepted. A company that signs its users in with its own identity
# provider sets AUTH_PROVIDER: "introspection" (OAuth 2.0 token introspection, RFC 7662) or
# "package.module:Name" (a class called with ``settings=`` that implements TokenVerifier).


class TokenVerifier(Protocol):
    async def verify(self, token: str) -> Principal:
        """The token's principal, or raise TokenError."""


class SharedSecretVerifier:
    """EngageHub's own HS256 tokens."""

    def __init__(self, secret: str, algorithm: str = "HS256") -> None:
        self.secret, self.algorithm = secret, algorithm

    async def verify(self, token: str) -> Principal:
        return verify_token(self.secret, token, self.algorithm)


class IntrospectionVerifier:
    """RFC 7662: ask the company's identity provider whether the token is active, and map its
    claims (``AUTH_TENANT_CLAIM``, ``AUTH_ROLE_CLAIM``) to a principal. Active answers are cached
    for ``AUTH_CACHE_SECONDS`` (never past the token's own expiry)."""

    def __init__(self, settings, http=None, clock=time.time) -> None:
        import httpx

        if not settings.auth_introspection_url:
            raise ValueError("AUTH_PROVIDER=introspection needs AUTH_INTROSPECTION_URL")
        self.settings = settings
        self.http = http or httpx.AsyncClient(timeout=3.0)
        self.clock = clock
        self._cache: dict[str, tuple[float, Principal]] = {}

    async def verify(self, token: str) -> Principal:
        now = self.clock()
        cached = self._cache.get(token)
        if cached and cached[0] > now:
            return cached[1]
        s = self.settings
        auth = (
            (s.auth_introspection_client_id, s.auth_introspection_client_secret)
            if s.auth_introspection_client_id
            else None
        )
        try:
            response = await self.http.post(s.auth_introspection_url, data={"token": token}, auth=auth)
        except Exception as exc:
            raise TokenError("identity provider unavailable") from exc
        if response.status_code != 200:
            raise TokenError(f"introspection failed: HTTP {response.status_code}")
        claims = response.json()
        if not claims.get("active"):
            raise TokenError("token is not active")
        tenant, role, subject = claims.get(s.auth_tenant_claim), claims.get(s.auth_role_claim), claims.get("sub")
        if not (tenant and role and subject) or role not in (ROLE_CUSTOMER, ROLE_AGENT, ROLE_ADMIN):
            raise TokenError("token lacks subject, tenant or a known role")
        principal = Principal(
            subject=subject, tenant_id=tenant, role=role, name=claims.get("name", ""),
            customer_id=subject if role == ROLE_CUSTOMER else None,
        )  # fmt: skip
        expires = min(now + s.auth_cache_seconds, float(claims.get("exp") or now + s.auth_cache_seconds))
        self._cache[token] = (expires, principal)
        return principal


class ChainVerifier:
    """Try each verifier in order; the first that accepts the token wins."""

    def __init__(self, verifiers: list[TokenVerifier]) -> None:
        self.verifiers = verifiers

    async def verify(self, token: str) -> Principal:
        error: TokenError | None = None
        for verifier in self.verifiers:
            try:
                return await verifier.verify(token)
            except TokenError as exc:
                error = exc
        raise error or TokenError("no verifier")


def build_verifier(settings) -> TokenVerifier:
    own = SharedSecretVerifier(settings.jwt_secret, settings.jwt_algorithm)
    provider = getattr(settings, "auth_provider", "") or ""
    if not provider:
        return own
    if provider == "introspection":
        return ChainVerifier([own, IntrospectionVerifier(settings)])
    from engagehub_common.plugins import build, is_object_path

    if is_object_path(provider):
        return ChainVerifier([own, build(provider, settings=settings)])
    raise ValueError(f"unknown AUTH_PROVIDER: {provider}")


def verifier_for(app) -> TokenVerifier:
    """The app's verifier, built once from its settings."""
    verifier = getattr(app.state, "token_verifier", None)
    if verifier is None:
        verifier = build_verifier(app.state.settings)
        app.state.token_verifier = verifier
    return verifier


async def authenticate(app, token: str) -> Principal:
    """Verify a token the way every HTTP route and WebSocket handshake of ``app`` does."""
    return await verifier_for(app).verify(token)


async def get_principal(request: Request) -> Principal:
    header = request.headers.get("authorization", "")
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "missing bearer token")
    try:
        principal = await authenticate(request.app, token)
    except TokenError as exc:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "invalid token") from exc
    request.state.principal = principal
    return principal


def require_roles(*roles: str):
    def dependency(principal: Principal = Depends(get_principal)) -> Principal:
        if principal.role not in roles:
            raise HTTPException(status.HTTP_403_FORBIDDEN, "insufficient role")
        return principal

    return dependency


def ensure_customer_access(principal: Principal, customer_id: str) -> None:
    """Customers reach only their own data. Staff stay inside their tenant by query scope."""
    if not principal.is_staff and principal.subject != customer_id:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "not found")
