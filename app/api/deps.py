"""Request-scoped dependencies."""

from __future__ import annotations

import hmac
from collections.abc import Iterator
from typing import Annotated

from fastapi import Depends, Header, Request
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.core.crypto import CredentialCipher
from app.core.errors import ServiceError
from app.providers.base import ActivityProvider


def get_session(request: Request) -> Iterator[Session]:
    with request.app.state.session_factory() as session:
        yield session


def get_settings_dep(request: Request) -> Settings:
    return request.app.state.settings


def get_providers(request: Request) -> dict[str, ActivityProvider]:
    return request.app.state.providers


def get_cipher(request: Request) -> CredentialCipher:
    return request.app.state.cipher


def correlation_id(request: Request) -> str:
    """The request ID (from Kong or generated) becomes the correlation ID of resulting events."""
    return getattr(request.state, "request_id", None) or "unknown"


def require_internal_token(
    request: Request, x_internal_token: Annotated[str | None, Header()] = None
) -> None:
    """Service-to-service authentication for /internal routes (never exposed through Kong)."""
    expected: str = request.app.state.settings.internal_service_token
    if not x_internal_token or not hmac.compare_digest(
        x_internal_token.encode(), expected.encode()
    ):
        raise ServiceError(401, "A valid internal service token is required.")


DbSession = Annotated[Session, Depends(get_session)]
AppSettings = Annotated[Settings, Depends(get_settings_dep)]
Providers = Annotated[dict[str, ActivityProvider], Depends(get_providers)]
Cipher = Annotated[CredentialCipher, Depends(get_cipher)]
CorrelationId = Annotated[str, Depends(correlation_id)]
