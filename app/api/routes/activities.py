"""Running activities of the authenticated user. Through Kong: /api/activities/v1/activities."""

from __future__ import annotations

import uuid
from datetime import date
from typing import Annotated, Literal

from fastapi import APIRouter, Query, Response, status

from app.api.deps import CorrelationId, DbSession
from app.api.schemas import AUTH_ERRORS, ErrorResponse
from app.core.security import CurrentPrincipal
from app.domain.activities import (
    Activity,
    ActivityPage,
    ActivitySource,
    ManualActivityCreate,
    ManualActivityUpdate,
    SortField,
)
from app.services import activities as service

router = APIRouter(prefix="/v1/activities", tags=["activities"], responses=AUTH_ERRORS)
NOT_FOUND = {404: {"model": ErrorResponse, "description": "Activity not found"}}
READ_ONLY = {409: {"model": ErrorResponse, "description": "Imported activities are read-only"}}


@router.get("", summary="List running activities (paginated, newest first by default)")
def list_activities(
    principal: CurrentPrincipal,
    session: DbSession,
    page: Annotated[int, Query(ge=1, le=10_000)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    date_from: Annotated[date | None, Query(description="Local date, inclusive")] = None,
    date_to: Annotated[date | None, Query(description="Local date, inclusive")] = None,
    source: ActivitySource | None = None,
    sort_by: SortField = "date",
    order: Literal["asc", "desc"] = "desc",
) -> ActivityPage:
    rows, total = service.list_activities(
        session,
        principal.user_key,
        page=page,
        page_size=page_size,
        date_from=date_from,
        date_to=date_to,
        source=source.value if source else None,
        sort_by=sort_by,
        order=order,
    )
    return ActivityPage(
        items=[service.to_api(row) for row in rows], total=total, page=page, page_size=page_size
    )


@router.post(
    "/manual",
    status_code=status.HTTP_201_CREATED,
    summary="Record a run manually (publishes activity.imported with source 'manual')",
)
def create_manual(
    data: ManualActivityCreate,
    principal: CurrentPrincipal,
    session: DbSession,
    correlation: CorrelationId,
) -> Activity:
    return service.to_api(service.create_manual(session, principal.user_key, data, correlation))


@router.get("/{activity_id}", summary="Activity details", responses=NOT_FOUND)
def get_activity(
    activity_id: uuid.UUID, principal: CurrentPrincipal, session: DbSession
) -> Activity:
    return service.to_api(service.get_owned(session, principal.user_key, activity_id))


@router.patch(
    "/{activity_id}", summary="Edit a manual activity", responses={**NOT_FOUND, **READ_ONLY}
)
def update_manual(
    activity_id: uuid.UUID,
    update: ManualActivityUpdate,
    principal: CurrentPrincipal,
    session: DbSession,
    correlation: CorrelationId,
) -> Activity:
    return service.to_api(
        service.update_manual(session, principal.user_key, activity_id, update, correlation)
    )


@router.delete(
    "/{activity_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete a manual activity",
    responses={**NOT_FOUND, **READ_ONLY},
)
def delete_manual(
    activity_id: uuid.UUID,
    principal: CurrentPrincipal,
    session: DbSession,
    correlation: CorrelationId,
) -> Response:
    service.delete_manual(session, principal.user_key, activity_id, correlation)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
