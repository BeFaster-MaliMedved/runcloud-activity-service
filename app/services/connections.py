"""Garmin (or demo) data-source connection management. Credentials never leave this module
unencrypted except to call the provider, and are never logged or returned."""

from __future__ import annotations

import hashlib
import logging

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.crypto import CredentialCipher
from app.core.errors import ServiceError
from app.db.models import ACTIVE_JOB_STATUSES, GarminConnection, SyncJob
from app.domain.activities import (
    Connection,
    DemoConnectionRequest,
    GarminKeyConnectionRequest,
)
from app.providers.base import (
    ActivityProvider,
    Credentials,
    InvalidCredentials,
    ProviderError,
)

logger = logging.getLogger(__name__)


def get_connection(session: Session, user_key: str) -> GarminConnection | None:
    return session.scalars(
        select(GarminConnection).where(GarminConnection.user_key == user_key)
    ).one_or_none()


def describe(
    session: Session, connection: GarminConnection | None, cipher: CredentialCipher
) -> Connection:
    if connection is None:
        return Connection(status="not_connected")
    active = session.scalars(
        select(SyncJob.id).where(
            SyncJob.connection_id == connection.id, SyncJob.status.in_(ACTIVE_JOB_STATUSES)
        )
    ).first()
    scenario = None
    if connection.provider == "demo":
        try:
            scenario = cipher.decrypt(connection.encrypted_credentials).get("scenario")
        except Exception:
            scenario = None
    return Connection(
        status=connection.status,  # type: ignore[arg-type]
        provider=connection.provider,  # type: ignore[arg-type]
        demo=connection.provider == "demo",
        scenario=scenario,
        connected_at=connection.created_at,
        last_successful_sync_at=connection.last_successful_sync_at,
        last_sync_attempt_at=connection.last_sync_attempt_at,
        last_error=connection.last_error,
        active_job_id=active,
    )


def connect(
    session: Session,
    user_key: str,
    request: GarminKeyConnectionRequest | DemoConnectionRequest,
    providers: dict[str, ActivityProvider],
    cipher: CredentialCipher,
) -> GarminConnection:
    provider = providers.get(request.provider)
    if provider is None:
        raise ServiceError(
            422, f"The '{request.provider}' data source is not enabled on this server."
        )

    credentials: Credentials
    if isinstance(request, GarminKeyConnectionRequest):
        credentials = {"api_key": request.api_key}
    else:
        # The demo seed is derived from the user identity: stable demo data per user.
        seed = hashlib.sha256(user_key.encode()).hexdigest()[:16]
        credentials = {"scenario": request.scenario, "seed": seed}

    try:
        info = provider.validate_connection(credentials)
    except InvalidCredentials as exc:
        raise ServiceError(422, exc.message, code="garmin_invalid_credentials") from None
    except ProviderError as exc:
        logger.warning("Connection validation failed for provider %s: %s", provider.name, exc.code)
        raise ServiceError(
            503,
            f"{exc.message} Try again later.",
            code="garmin_unavailable",
            headers={"Retry-After": "60"},
        ) from None

    encrypted = cipher.encrypt(credentials)
    connection = get_connection(session, user_key)
    if connection is None:
        connection = GarminConnection(user_key=user_key)
        session.add(connection)
    connection.provider = provider.name
    connection.encrypted_credentials = encrypted
    connection.external_account_id = info.external_account_id
    connection.status = "connected"
    connection.last_error = None
    session.flush()
    logger.info("Data source connected (provider=%s)", provider.name)
    return connection


def disconnect(
    session: Session,
    user_key: str,
    providers: dict[str, ActivityProvider],
    cipher: CredentialCipher,
) -> None:
    """Delete the connection and its encrypted credentials. Imported activities are kept."""
    connection = get_connection(session, user_key)
    if connection is None:
        raise ServiceError(404, "No data source is connected.")
    provider = providers.get(connection.provider)
    if provider is not None:
        try:
            provider.disconnect(cipher.decrypt(connection.encrypted_credentials))
        except Exception:
            logger.warning("Provider-side disconnect failed (provider=%s)", connection.provider)
    # Active jobs of this connection are failed so the worker stops them.
    for job in session.scalars(
        select(SyncJob).where(
            SyncJob.connection_id == connection.id, SyncJob.status.in_(ACTIVE_JOB_STATUSES)
        )
    ):
        job.status = "failed"
        job.error_summary = "Cancelled: the data source was disconnected."
    session.delete(connection)
    session.commit()
