"""Credential primitives: token hashing, API keys, Argon2id passwords, field validation."""

from __future__ import annotations

import asyncio
import hashlib
import re
import secrets

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError

API_KEY_PREFIX = "whk_"
API_KEY_DISPLAY_CHARS = 6
USERNAME_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]{1,31}$")
PASSWORD_MIN = 12
PASSWORD_MAX = 1024


def hash_token(token: str) -> str:
    """sha256 hex of a bearer secret; the only form secrets are stored in."""
    return hashlib.sha256(token.encode()).hexdigest()


def new_api_key() -> tuple[str, str, str]:
    """Return (token, sha256 hash, non-secret display prefix)."""
    token = API_KEY_PREFIX + secrets.token_urlsafe(32)
    return token, hash_token(token), token[: len(API_KEY_PREFIX) + API_KEY_DISPLAY_CHARS]


def new_secret() -> str:
    return secrets.token_urlsafe(32)


def normalize_username(value: str) -> str:
    """Lowercase username usable in a Tailnet tag (``tag:wh-personal-<username>``)."""
    username = value.strip().lower()
    if not USERNAME_PATTERN.fullmatch(username):
        raise ValueError("username must be 2-32 characters of a-z, 0-9 and -, not starting with -")
    return username


def validate_password(value: str) -> str:
    if not PASSWORD_MIN <= len(value) <= PASSWORD_MAX:
        raise ValueError(f"password must be {PASSWORD_MIN}-{PASSWORD_MAX} characters")
    return value


def validate_display_name(value: str) -> str:
    value = value.strip()
    if not 1 <= len(value) <= 100:
        raise ValueError("display_name must be 1-100 characters")
    return value


def validate_label(value: str) -> str:
    value = value.strip()
    if not 1 <= len(value) <= 100:
        raise ValueError("label must be 1-100 characters")
    return value


class PasswordService:
    """Argon2id hashing off the event loop; unknown users cost one verification too."""

    def __init__(self, hasher: PasswordHasher | None = None) -> None:
        self._hasher = hasher or PasswordHasher()
        self._dummy_hash = self._hasher.hash(secrets.token_urlsafe(24))

    async def hash(self, password: str) -> str:
        return await asyncio.to_thread(self._hasher.hash, password)

    def _verify(self, password_hash: str, password: str) -> bool:
        try:
            return self._hasher.verify(password_hash, password)
        except (VerifyMismatchError, VerificationError, InvalidHashError):
            return False

    async def verify(self, password_hash: str | None, password: str) -> bool:
        if password_hash is None:
            await asyncio.to_thread(self._verify, self._dummy_hash, password)
            return False
        return await asyncio.to_thread(self._verify, password_hash, password)

    def needs_rehash(self, password_hash: str) -> bool:
        return self._hasher.check_needs_rehash(password_hash)
