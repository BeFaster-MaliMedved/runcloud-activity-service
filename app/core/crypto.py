"""Encryption of data-source credentials at rest (Fernet: AES-128-CBC + HMAC-SHA256).

Keys come from CREDENTIALS_ENCRYPTION_KEYS (environment / secret store). Several keys may be
configured: the first encrypts, all of them decrypt, so keys can be rotated without downtime.
"""

from __future__ import annotations

import json
from typing import Any

from cryptography.fernet import Fernet, InvalidToken, MultiFernet


class CredentialDecryptionError(RuntimeError):
    """Stored credentials cannot be decrypted with any configured key."""


class CredentialCipher:
    def __init__(self, keys: list[str]) -> None:
        if not keys:
            raise ValueError("at least one encryption key is required")
        self._fernet = MultiFernet([Fernet(key) for key in keys])

    def encrypt(self, credentials: dict[str, Any]) -> bytes:
        return self._fernet.encrypt(json.dumps(credentials, separators=(",", ":")).encode())

    def decrypt(self, token: bytes) -> dict[str, Any]:
        try:
            return json.loads(self._fernet.decrypt(token))
        except InvalidToken:
            raise CredentialDecryptionError(
                "Stored credentials cannot be decrypted (encryption key changed?)."
            ) from None

    def rotate(self, token: bytes) -> bytes:
        """Re-encrypt with the current primary key."""
        return self._fernet.rotate(token)
