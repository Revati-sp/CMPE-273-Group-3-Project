"""Drop credential fields before they are written to an audit record."""

from __future__ import annotations

SECRET_KEYS = frozenset(
    {
        "password",
        "password_hash",
        "token",
        "access_token",
        "refresh_token",
        "secret",
        "authorization",
        "jwt",
        "api_key",
        "jwt_secret",
    }
)


def scrub(value):
    """Replace secret keys anywhere in a dict or list. Other values pass through."""
    if isinstance(value, dict):
        cleaned = {}
        for key, item in value.items():
            if str(key).lower() in SECRET_KEYS:
                cleaned[key] = "[redacted]"
            else:
                cleaned[key] = scrub(item)
        return cleaned
    if isinstance(value, list):
        return [scrub(item) for item in value]
    return value
