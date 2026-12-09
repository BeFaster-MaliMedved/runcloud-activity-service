"""Internal (service-to-service) endpoints. Not routed by Kong (it answers 404 for /internal);
authenticated with the shared X-Internal-Token. The scheduled-sync trigger is what a future
Azure Function timer will call; locally `make trigger-sync` runs the same logic via the CLI."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from app.api.deps import AppSettings, CorrelationId, DbSession, require_internal_token
from app.api.schemas import ErrorResponse
from app.domain.activities import ScheduledSyncResult
from app.services import sync

router = APIRouter(
    prefix="/internal/v1",
    tags=["internal"],
    dependencies=[Depends(require_internal_token)],
    responses={401: {"model": ErrorResponse, "description": "Missing or wrong internal token"}},
)


@router.post("/sync/scheduled", summary="Queue incremental syncs for all healthy connections")
def scheduled_sync(
    session: DbSession, settings: AppSettings, correlation: CorrelationId
) -> ScheduledSyncResult:
    return ScheduledSyncResult(**sync.queue_scheduled(session, settings, correlation))
