"""The Keycloak realm matches the auth service's demo users, and Compose points the services at it."""

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "libs" / "common"))
from engagehub_common.auth import ROLE_ADMIN, ROLE_AGENT, ROLE_CUSTOMER  # noqa: E402

ROLES = {"ROLE_CUSTOMER": ROLE_CUSTOMER, "ROLE_AGENT": ROLE_AGENT, "ROLE_ADMIN": ROLE_ADMIN}
REALM = json.loads((ROOT / "deploy" / "keycloak" / "engagehub-realm.json").read_text())
COMPOSE = (ROOT / "docker-compose.yml").read_text()


def demo_users() -> set[tuple[str, str, str, str, str]]:
    text = (ROOT / "services" / "auth-service" / "app" / "main.py").read_text()
    rows = re.findall(r'\("([^"]+)", "([^"]+)", "([^"]+)", "([^"]+)", (ROLE_[A-Z]+)\)', text)
    return {(user_id, tenant, email, name, ROLES[role]) for user_id, tenant, email, name, role in rows}


def test_realm_users_match_the_auth_service():
    seeded = demo_users()
    assert len(seeded) == 13
    imported = set()
    for user in REALM["users"]:
        name = f"{user['firstName']} {user['lastName']}".strip()
        attributes = user["attributes"]
        imported.add((user["id"], attributes["tenant_id"][0], user["email"], name, attributes["role"][0]))
        assert user["credentials"] == [{"type": "password", "value": "${DEMO_PASSWORD}", "temporary": False}]
        assert user["username"] == user["email"]
    assert imported == seeded


def test_web_client_is_public_and_requires_pkce():
    web = next(client for client in REALM["clients"] if client["clientId"] == "engagehub-web")
    assert web["publicClient"] is True
    assert web["standardFlowEnabled"] is True
    assert web["directAccessGrantsEnabled"] is False
    assert web["implicitFlowEnabled"] is False
    assert web["attributes"]["pkce.code.challenge.method"] == "S256"
    assert any("${GATEWAY_PORT}/oauth/callback" in uri for uri in web["redirectUris"])
    assert "http://localhost:5173/oauth/callback" in web["redirectUris"]
    mappers = {mapper["name"]: mapper for mapper in web["protocolMappers"]}
    assert mappers["audience-engagehub-api"]["config"]["included.client.audience"] == "engagehub-api"
    for claim in ("tenant_id", "role"):
        assert mappers[claim]["config"]["introspection.token.claim"] == "true"


def test_api_client_can_only_introspect():
    api = next(client for client in REALM["clients"] if client["clientId"] == "engagehub-api")
    assert api["publicClient"] is False
    assert api["secret"] == "${OIDC_API_CLIENT_SECRET}"
    assert api["standardFlowEnabled"] is False
    assert api["directAccessGrantsEnabled"] is False
    assert api["serviceAccountsEnabled"] is False


def test_role_and_tenant_are_admin_only_and_registration_is_off():
    assert REALM["registrationAllowed"] is False
    assert REALM["accessTokenLifespan"] == 28800
    raw = REALM["components"]["org.keycloak.userprofile.UserProfileProvider"][0]["config"]["kc.user.profile.config"][0]
    profile = json.loads(raw)
    for name in ("tenant_id", "role"):
        attribute = next(item for item in profile["attributes"] if item["name"] == name)
        assert attribute["permissions"] == {"view": ["admin"], "edit": ["admin"]}


def test_compose_introspects_keycloak_without_waiting_for_it():
    assert "AUTH_PROVIDER: introspection" in COMPOSE
    assert "http://keycloak:8080/realms/engagehub/protocol/openid-connect/token/introspect" in COMPOSE
    assert "quay.io/keycloak/keycloak:26.8.2" in COMPOSE
    assert "engagehub-realm.json" in COMPOSE
    assert "VITE_OIDC_AUTHORITY: http://localhost:${KEYCLOAK_PORT:-18081}/realms/engagehub" in COMPOSE
    shared = COMPOSE.split("x-service:")[1].split("services:")[0]
    assert "keycloak" not in shared
