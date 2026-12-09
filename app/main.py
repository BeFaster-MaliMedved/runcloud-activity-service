"""FastAPI application factory for the RunCloud Activity Service.

Run with: uvicorn --factory app.main:create_app
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from app.api.routes import activities, auth, connection, health, internal, root
from app.api.schemas import ErrorResponse
from app.core.config import SERVICE_TITLE, SERVICE_VERSION, Settings, get_settings
from app.core.crypto import CredentialCipher
from app.core.errors import register_exception_handlers
from app.core.logging import configure_logging
from app.core.middleware import RequestIdMiddleware
from app.core.security import create_token_validator
from app.db.session import create_db_engine, create_session_factory
from app.providers import build_providers


def create_app(
    settings: Settings | None = None,
    *,
    auth_transport: httpx.BaseTransport | None = None,
    garmin_transport: httpx.BaseTransport | None = None,
) -> FastAPI:
    """`auth_transport` / `garmin_transport` let tests serve OIDC metadata/JWKS and a Garmin
    stub without network access."""
    settings = settings or get_settings()
    configure_logging(settings.log_level)
    auth_http = httpx.Client(timeout=settings.auth_http_timeout_seconds, transport=auth_transport)
    garmin_http = httpx.Client(
        timeout=settings.garmin_http_timeout_seconds, transport=garmin_transport
    )
    engine = create_db_engine(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            engine.dispose()
            auth_http.close()
            garmin_http.close()

    app = FastAPI(
        title=f"RunCloud {SERVICE_TITLE}",
        version=SERVICE_VERSION,
        description=(
            "Garmin account connections, activity synchronization, imported and "
            "manual running activities, normalization and deduplication."
        ),
        lifespan=lifespan,
        responses={500: {"model": ErrorResponse}},
    )
    app.state.settings = settings
    app.state.token_validator = create_token_validator(settings, auth_http)
    app.state.engine = engine
    app.state.session_factory = create_session_factory(engine)
    app.state.providers = build_providers(settings, garmin_http)
    app.state.cipher = CredentialCipher(settings.encryption_keys)

    app.add_middleware(RequestIdMiddleware)
    register_exception_handlers(app)
    app.include_router(root.router)
    app.include_router(health.router)
    app.include_router(auth.router)
    app.include_router(activities.router)
    app.include_router(connection.router)
    app.include_router(internal.router)
    return app
