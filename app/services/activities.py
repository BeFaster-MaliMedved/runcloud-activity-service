"""Running activities: listing, manual entry and the deduplicating import upsert."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Literal

from sqlalchemy import func, literal_column, or_, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from app.core.errors import ServiceError
from app.db.models import RunningActivity
from app.domain.activities import (
    Activity,
    ManualActivityCreate,
    ManualActivityUpdate,
    SortField,
    _check_manual,
)
from app.domain.normalization import NormalizedActivity, pace_s_per_km
from app.services import events

UPDATABLE_FIELDS = (
    "name",
    "activity_type",
    "start_time",
    "local_start_time",
    "local_date",
    "utc_offset_minutes",
    "distance_m",
    "moving_duration_s",
    "elapsed_duration_s",
    "average_pace_s_per_km",
    "average_heart_rate",
    "max_heart_rate",
    "elevation_gain_m",
    "calories",
)
SORT_COLUMNS = {
    "date": RunningActivity.start_time,
    "distance": RunningActivity.distance_m,
    "duration": RunningActivity.elapsed_duration_s,
    "pace": RunningActivity.average_pace_s_per_km,
}
MAX_LIST_RANGE_DAYS = 3 * 366


def to_api(activity: RunningActivity) -> Activity:
    return Activity.model_validate(
        {
            **{c: getattr(activity, c) for c in Activity.model_fields if c != "editable"},
            "editable": activity.source == "manual",
        }
    )


# ------------------------------------------------------------------------------- queries
def list_activities(
    session: Session,
    user_key: str,
    *,
    page: int,
    page_size: int,
    date_from=None,
    date_to=None,
    source: str | None = None,
    sort_by: SortField = "date",
    order: Literal["asc", "desc"] = "desc",
) -> tuple[list[RunningActivity], int]:
    if date_from and date_to:
        if date_to < date_from:
            raise ServiceError(422, "date_to must be on or after date_from.")
        if (date_to - date_from).days > MAX_LIST_RANGE_DAYS:
            raise ServiceError(422, f"The date range can span at most {MAX_LIST_RANGE_DAYS} days.")
    conditions = [RunningActivity.user_key == user_key]
    if date_from:
        conditions.append(RunningActivity.local_date >= date_from)
    if date_to:
        conditions.append(RunningActivity.local_date <= date_to)
    if source:
        conditions.append(RunningActivity.source == source)
    total = (
        session.scalar(select(func.count()).select_from(RunningActivity).where(*conditions)) or 0
    )
    column = SORT_COLUMNS[sort_by]
    ordering = column.asc().nulls_last() if order == "asc" else column.desc().nulls_last()
    rows = session.scalars(
        select(RunningActivity)
        .where(*conditions)
        .order_by(ordering, RunningActivity.id)
        .offset((page - 1) * page_size)
        .limit(page_size)
    ).all()
    return list(rows), int(total)


def get_owned(session: Session, user_key: str, activity_id: uuid.UUID) -> RunningActivity:
    activity = session.scalars(
        select(RunningActivity).where(
            RunningActivity.id == activity_id, RunningActivity.user_key == user_key
        )
    ).one_or_none()
    if activity is None:
        # Another user's activity is indistinguishable from a missing one.
        raise ServiceError(404, "Activity not found.")
    return activity


# ------------------------------------------------------------------------------- manual entry
def _manual_times(local_date, start_time, offset):
    local = datetime.combine(local_date, start_time.replace(tzinfo=None, second=0, microsecond=0))
    utc = (local - timedelta(minutes=offset)).replace(tzinfo=UTC)
    if utc > datetime.now(UTC) + timedelta(hours=1):
        raise ServiceError(422, "A manual activity cannot start in the future.")
    return local, utc


def create_manual(
    session: Session, user_key: str, data: ManualActivityCreate, correlation_id: str
) -> RunningActivity:
    local, utc = _manual_times(data.local_date, data.start_time, data.utc_offset_minutes)
    activity = RunningActivity(
        id=uuid.uuid4(),
        user_key=user_key,
        source="manual",
        external_id=None,
        name=data.name or None,
        activity_type="running",
        start_time=utc,
        local_start_time=local,
        local_date=local.date(),
        utc_offset_minutes=data.utc_offset_minutes,
        distance_m=round(data.distance_m, 1),
        moving_duration_s=None,
        elapsed_duration_s=data.duration_s,
        average_pace_s_per_km=pace_s_per_km(data.distance_m, data.duration_s),
        average_heart_rate=data.average_heart_rate,
    )
    session.add(activity)
    session.flush()
    events.add_event(
        session,
        event_type=events.ACTIVITY_IMPORTED,
        aggregate_id=str(activity.id),
        user_key=user_key,
        payload={"activity": events.activity_summary(activity)},
        correlation_id=correlation_id,
    )
    session.commit()
    session.refresh(activity)
    return activity


def _require_manual(activity: RunningActivity) -> None:
    if activity.source != "manual":
        raise ServiceError(
            409,
            "Imported activities are read-only: change them in Garmin Connect and synchronize.",
            code="activity_read_only",
        )


def update_manual(
    session: Session,
    user_key: str,
    activity_id: uuid.UUID,
    update: ManualActivityUpdate,
    correlation_id: str,
) -> RunningActivity:
    activity = get_owned(session, user_key, activity_id)
    _require_manual(activity)
    fields = update.model_fields_set
    distance = update.distance_m if update.distance_m is not None else activity.distance_m
    duration = update.duration_s if update.duration_s is not None else activity.elapsed_duration_s
    try:
        _check_manual(distance, duration)
    except ValueError as exc:
        raise ServiceError(422, str(exc)) from None
    if fields & {"local_date", "start_time", "utc_offset_minutes"}:
        offset = (
            update.utc_offset_minutes
            if update.utc_offset_minutes is not None
            else activity.utc_offset_minutes
        )
        local, utc = _manual_times(
            update.local_date or activity.local_date,
            update.start_time or activity.local_start_time.time(),
            offset,
        )
        activity.local_start_time, activity.local_date = local, local.date()
        activity.start_time, activity.utc_offset_minutes = utc, offset
    activity.distance_m = round(distance, 1)
    activity.elapsed_duration_s = duration
    activity.average_pace_s_per_km = pace_s_per_km(distance, duration)
    if "name" in fields:
        activity.name = update.name or None
    if "average_heart_rate" in fields:
        activity.average_heart_rate = update.average_heart_rate
    session.flush()
    events.add_event(
        session,
        event_type=events.ACTIVITY_UPDATED,
        aggregate_id=str(activity.id),
        user_key=user_key,
        payload={"activity": events.activity_summary(activity)},
        correlation_id=correlation_id,
    )
    session.commit()
    session.refresh(activity)
    return activity


def delete_manual(
    session: Session, user_key: str, activity_id: uuid.UUID, correlation_id: str
) -> None:
    activity = get_owned(session, user_key, activity_id)
    _require_manual(activity)
    events.add_event(
        session,
        event_type=events.ACTIVITY_DELETED,
        aggregate_id=str(activity.id),
        user_key=user_key,
        payload={"activity_id": str(activity.id), "source": activity.source},
        correlation_id=correlation_id,
    )
    session.delete(activity)
    session.commit()


# ------------------------------------------------------------------------------- import
UpsertResult = Literal["imported", "updated", "unchanged"]


def upsert_imported(
    session: Session,
    user_key: str,
    source: str,
    normalized: NormalizedActivity,
    correlation_id: str,
) -> UpsertResult:
    """Insert, or update only if a field changed; queue the matching event. Caller commits.

    Concurrency-safe: INSERT ... ON CONFLICT on the unique (user_key, source, external_id) index.
    """
    values = {"user_key": user_key, "source": source, **normalized.values()}
    stmt = insert(RunningActivity).values(id=uuid.uuid4(), **values)
    excluded = stmt.excluded
    stmt = stmt.on_conflict_do_update(
        index_elements=["user_key", "source", "external_id"],
        index_where=text("external_id IS NOT NULL"),
        set_={**{f: excluded[f] for f in UPDATABLE_FIELDS}, "updated_at": func.now()},
        where=or_(
            *[getattr(RunningActivity, f).is_distinct_from(excluded[f]) for f in UPDATABLE_FIELDS]
        ),
    ).returning(RunningActivity.id, literal_column("(xmax = 0)").label("inserted"))
    row = session.execute(stmt).first()
    if row is None:
        return "unchanged"
    activity = session.get_one(RunningActivity, row.id, populate_existing=True)
    event_type = events.ACTIVITY_IMPORTED if row.inserted else events.ACTIVITY_UPDATED
    events.add_event(
        session,
        event_type=event_type,
        aggregate_id=str(activity.id),
        user_key=user_key,
        payload={"activity": events.activity_summary(activity)},
        correlation_id=correlation_id,
    )
    return "imported" if row.inserted else "updated"
