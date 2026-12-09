"""Data-source connection and synchronization of the authenticated user.

Through Kong: /api/activities/v1/connection and /api/activities/v1/sync/...
"""

from __future__ import annotations

import uuid
from typing import Annotated

from fastapi import APIRouter, Query, Response, status

from app.api.deps import AppSettings, Cipher, CorrelationId, DbSession, Providers
from app.api.schemas import AUTH_ERRORS, ErrorResponse
from app.core.errors import ServiceError
from app.core.security import CurrentPrincipal
from app.db.models import SyncJob as SyncJobModel
from app.domain.activities import Connection, ConnectionRequest, SyncJob, SyncRequestResult
from app.services import connections, sync

router = APIRouter(prefix="/v1", tags=["connection"], responses=AUTH_ERRORS)


def _job(job: SyncJobModel) -> SyncJob:
    return SyncJob.model_validate(job, from_attributes=True)


@router.get("/connection", summary="Connection status (credentials are never returned)")
def get_connection(principal: CurrentPrincipal, session: DbSession, cipher: Cipher) -> Connection:
    return connections.describe(
        session, connections.get_connection(session, principal.user_key), cipher
    )


@router.post(
    "/connection",
    summary="Connect Garmin (own Personal API key) or demo data; queues the initial sync",
    responses={
        422: {"model": ErrorResponse, "description": "Rejected credentials or provider disabled"},
        503: {"model": ErrorResponse, "description": "Garmin unreachable"},
    },
)
def connect(
    request: ConnectionRequest,
    principal: CurrentPrincipal,
    session: DbSession,
    settings: AppSettings,
    providers: Providers,
    cipher: Cipher,
    correlation: CorrelationId,
) -> Connection:
    connection = connections.connect(session, principal.user_key, request, providers, cipher)
    sync.request_sync(session, settings, connection, "initial", correlation)
    session.commit()
    return connections.describe(session, connection, cipher)


@router.delete(
    "/connection",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Disconnect: deletes the stored credentials (imported activities are kept)",
    responses={404: {"model": ErrorResponse, "description": "Nothing connected"}},
)
def disconnect(
    principal: CurrentPrincipal, session: DbSession, providers: Providers, cipher: Cipher
) -> Response:
    connections.disconnect(session, principal.user_key, providers, cipher)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post(
    "/sync",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Request a manual synchronization (returns the active job if one exists)",
    responses={
        404: {"model": ErrorResponse, "description": "Nothing connected"},
        409: {"model": ErrorResponse, "description": "Reconnection required"},
        429: {"model": ErrorResponse, "description": "Requested too soon after the last one"},
    },
)
def request_sync(
    principal: CurrentPrincipal,
    session: DbSession,
    settings: AppSettings,
    correlation: CorrelationId,
) -> SyncRequestResult:
    connection = connections.get_connection(session, principal.user_key)
    if connection is None:
        raise ServiceError(404, "Connect Garmin or the demo data source first.")
    job, created = sync.request_sync(session, settings, connection, "manual", correlation)
    session.commit()
    return SyncRequestResult(job=_job(job), created=created)


@router.get("/sync/history", summary="Recent synchronization jobs, newest first")
def sync_history(
    principal: CurrentPrincipal,
    session: DbSession,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> list[SyncJob]:
    return [_job(job) for job in sync.history(session, principal.user_key, limit)]


@router.get(
    "/sync/{job_id}",
    summary="Status of one synchronization job",
    responses={404: {"model": ErrorResponse, "description": "Job not found"}},
)
def sync_status(job_id: uuid.UUID, principal: CurrentPrincipal, session: DbSession) -> SyncJob:
    return _job(sync.get_owned_job(session, principal.user_key, job_id))
