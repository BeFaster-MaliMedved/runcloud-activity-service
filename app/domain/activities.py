"""API schemas of the Activity Service (requests forbid unknown fields)."""

from __future__ import annotations

import uuid
from datetime import date, datetime, time
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from app.domain.normalization import MIN_PLAUSIBLE_PACE_S_PER_KM
from app.providers.demo import SCENARIOS

_REQUEST = ConfigDict(extra="forbid")
Name = Annotated[str, StringConstraints(strip_whitespace=True, max_length=200)]

MAX_MANUAL_DISTANCE_M = 500_000
MAX_MANUAL_DURATION_S = 48 * 3600


class ActivitySource(StrEnum):
    GARMIN = "garmin"
    MANUAL = "manual"
    DEMO = "demo"


# ------------------------------------------------------------------------------- activities
class Activity(BaseModel):
    id: uuid.UUID
    source: ActivitySource
    external_id: str | None
    name: str | None
    activity_type: str
    start_time: datetime
    local_start_time: datetime
    local_date: date
    utc_offset_minutes: int
    distance_m: float
    moving_duration_s: float | None
    elapsed_duration_s: float
    average_pace_s_per_km: float | None
    average_heart_rate: int | None
    max_heart_rate: int | None
    elevation_gain_m: float | None
    calories: float | None
    editable: bool = Field(description="Only manual activities can be edited or deleted.")
    created_at: datetime
    updated_at: datetime


class ActivityPage(BaseModel):
    items: list[Activity]
    total: int
    page: int
    page_size: int


SortField = Literal["date", "distance", "duration", "pace"]


def _check_manual(distance_m: float, duration_s: float) -> None:
    if duration_s / (distance_m / 1000) < MIN_PLAUSIBLE_PACE_S_PER_KM:
        raise ValueError("pace is faster than 2:00 min/km: check distance and duration")


class ManualActivityCreate(BaseModel):
    model_config = _REQUEST

    local_date: date = Field(description="Date of the run in your local time zone.")
    start_time: time = Field(default=time(12, 0), description="Local start time (HH:MM).")
    utc_offset_minutes: int = Field(
        default=0, ge=-840, le=840, description="Your UTC offset at the time of the run."
    )
    distance_m: float = Field(gt=0, le=MAX_MANUAL_DISTANCE_M)
    duration_s: float = Field(gt=0, le=MAX_MANUAL_DURATION_S, description="Elapsed duration.")
    name: Name | None = None
    average_heart_rate: int | None = Field(default=None, ge=25, le=250)

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.local_date < date(1990, 1, 1):
            raise ValueError("local_date is too far in the past")
        _check_manual(self.distance_m, self.duration_s)
        return self


class ManualActivityUpdate(BaseModel):
    model_config = _REQUEST

    local_date: date | None = None
    start_time: time | None = None
    utc_offset_minutes: int | None = Field(default=None, ge=-840, le=840)
    distance_m: float | None = Field(default=None, gt=0, le=MAX_MANUAL_DISTANCE_M)
    duration_s: float | None = Field(default=None, gt=0, le=MAX_MANUAL_DURATION_S)
    name: Name | None = None
    average_heart_rate: int | None = Field(default=None, ge=25, le=250)


# ------------------------------------------------------------------------------- connection
ConnectionStatus = Literal["not_connected", "connected", "error", "reauthorization_required"]


class GarminKeyConnectionRequest(BaseModel):
    """Connect the official Garmin Connect Personal API with the user's own API key."""

    model_config = _REQUEST

    provider: Literal["garmin_personal"]
    api_key: Annotated[
        str, StringConstraints(strip_whitespace=True, min_length=8, max_length=512)
    ] = Field(description="Personal API key from Garmin Connect. Stored encrypted; never returned.")


class DemoConnectionRequest(BaseModel):
    """Connect the demo data source (deterministic sample data, no Garmin account)."""

    model_config = _REQUEST

    provider: Literal["demo"]
    scenario: Literal[SCENARIOS] = "normal"  # type: ignore[valid-type]


ConnectionRequest = Annotated[
    GarminKeyConnectionRequest | DemoConnectionRequest, Field(discriminator="provider")
]


class Connection(BaseModel):
    status: ConnectionStatus
    provider: Literal["garmin_personal", "demo"] | None = None
    demo: bool = Field(
        default=False, description="True for the demo data source (not real Garmin data)."
    )
    scenario: str | None = Field(default=None, description="Demo scenario, if demo.")
    connected_at: datetime | None = None
    last_successful_sync_at: datetime | None = None
    last_sync_attempt_at: datetime | None = None
    last_error: str | None = None
    active_job_id: uuid.UUID | None = None


# ------------------------------------------------------------------------------- sync
JobStatus = Literal["queued", "running", "completed", "failed", "retry_pending"]


class SyncJob(BaseModel):
    id: uuid.UUID
    provider: str
    sync_type: Literal["initial", "manual", "scheduled"]
    status: JobStatus
    range_start: date
    range_end: date
    fetched_count: int
    imported_count: int
    updated_count: int
    skipped_count: int
    deleted_count: int
    error_summary: str | None
    retry_count: int
    next_attempt_at: datetime | None
    started_at: datetime | None
    finished_at: datetime | None
    created_at: datetime


class SyncRequestResult(BaseModel):
    job: SyncJob
    created: bool = Field(
        description="False when an active job already existed and is returned instead."
    )


class ScheduledSyncResult(BaseModel):
    queued: int
    already_active: int
    skipped: int
