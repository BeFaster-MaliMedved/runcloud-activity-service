"""Activity Service persistence models (activity_db only).

`user_key` is the stable identity from the verified access token: "<tenant id>:<object id>"
(Milestone 2). Instants are stored in UTC; `local_start_time` + `local_date` keep the wall-clock
time in the athlete's time zone so activities appear on the right day.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Identity,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    String,
    Text,
    Uuid,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}

ACTIVE_JOB_STATUSES = ("queued", "running", "retry_pending")


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class GarminConnection(TimestampMixin, Base):
    """One data-source connection per user. Credentials are Fernet-encrypted, never returned."""

    __tablename__ = "garmin_connections"
    __table_args__ = (
        CheckConstraint("provider IN ('garmin_personal', 'demo')", name="provider_valid"),
        CheckConstraint(
            "status IN ('connected', 'error', 'reauthorization_required')", name="status_valid"
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    user_key: Mapped[str] = mapped_column(String(160), nullable=False, unique=True)
    provider: Mapped[str] = mapped_column(String(32), nullable=False)
    external_account_id: Mapped[str | None] = mapped_column(String(128))
    encrypted_credentials: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    last_successful_sync_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_sync_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(String(500))


class RunningActivity(TimestampMixin, Base):
    __tablename__ = "running_activities"
    __table_args__ = (
        CheckConstraint("source IN ('garmin', 'manual', 'demo')", name="source_valid"),
        CheckConstraint(
            "(source = 'manual') = (external_id IS NULL)", name="external_id_matches_source"
        ),
        CheckConstraint("distance_m >= 0 AND distance_m <= 1000000", name="distance_valid"),
        CheckConstraint(
            "elapsed_duration_s > 0 AND elapsed_duration_s <= 604800", name="elapsed_valid"
        ),
        CheckConstraint(
            "moving_duration_s IS NULL OR (moving_duration_s > 0 AND moving_duration_s <= 604800)",
            name="moving_valid",
        ),
        CheckConstraint(
            "average_heart_rate IS NULL OR average_heart_rate BETWEEN 25 AND 250",
            name="avg_hr_valid",
        ),
        CheckConstraint(
            "max_heart_rate IS NULL OR max_heart_rate BETWEEN 25 AND 250", name="max_hr_valid"
        ),
        CheckConstraint("utc_offset_minutes BETWEEN -840 AND 840", name="utc_offset_valid"),
        # Deduplication: one row per (user, source, external activity id). Manual activities
        # have no external id and are never deduplicated.
        Index(
            "uq_running_activities_external",
            "user_key",
            "source",
            "external_id",
            unique=True,
            postgresql_where=text("external_id IS NOT NULL"),
        ),
        Index("ix_running_activities_user_start", "user_key", "start_time"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    user_key: Mapped[str] = mapped_column(String(160), nullable=False)
    source: Mapped[str] = mapped_column(String(16), nullable=False)
    external_id: Mapped[str | None] = mapped_column(String(64))
    name: Mapped[str | None] = mapped_column(String(200))
    activity_type: Mapped[str] = mapped_column(String(64), nullable=False)
    start_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    local_start_time: Mapped[datetime] = mapped_column(DateTime(timezone=False), nullable=False)
    local_date: Mapped[date] = mapped_column(Date, nullable=False)
    utc_offset_minutes: Mapped[int] = mapped_column(Integer, nullable=False)
    distance_m: Mapped[float] = mapped_column(Float, nullable=False)
    moving_duration_s: Mapped[float | None] = mapped_column(Float)
    elapsed_duration_s: Mapped[float] = mapped_column(Float, nullable=False)
    average_pace_s_per_km: Mapped[float | None] = mapped_column(Float)
    average_heart_rate: Mapped[int | None] = mapped_column(Integer)
    max_heart_rate: Mapped[int | None] = mapped_column(Integer)
    elevation_gain_m: Mapped[float | None] = mapped_column(Float)
    calories: Mapped[float | None] = mapped_column(Float)


class SyncJob(TimestampMixin, Base):
    __tablename__ = "sync_jobs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('queued', 'running', 'completed', 'failed', 'retry_pending')",
            name="status_valid",
        ),
        CheckConstraint("sync_type IN ('initial', 'manual', 'scheduled')", name="sync_type_valid"),
        CheckConstraint("range_end >= range_start", name="range_valid"),
        # At most one active job per connection: duplicate requests reuse the active job.
        Index(
            "uq_sync_jobs_one_active_per_connection",
            "connection_id",
            unique=True,
            postgresql_where=text("status IN ('queued', 'running', 'retry_pending')"),
        ),
        Index("ix_sync_jobs_user_created", "user_key", "created_at"),
        Index("ix_sync_jobs_claimable", "status", "next_attempt_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    user_key: Mapped[str] = mapped_column(String(160), nullable=False)
    connection_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("garmin_connections.id", ondelete="SET NULL")
    )
    provider: Mapped[str] = mapped_column(String(32), nullable=False)
    sync_type: Mapped[str] = mapped_column(String(16), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="queued")
    range_start: Mapped[date] = mapped_column(Date, nullable=False)
    range_end: Mapped[date] = mapped_column(Date, nullable=False)
    fetched_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    imported_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    updated_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    skipped_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    deleted_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_summary: Mapped[str | None] = mapped_column(String(500))
    retry_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    locked_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # New for every claim: the worker holding this token is the only one allowed to write.
    lease_token: Mapped[uuid.UUID | None] = mapped_column(Uuid)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    correlation_id: Mapped[str] = mapped_column(String(128), nullable=False)


class OutboxEvent(Base):
    """Transactional outbox: written in the same transaction as the change it describes."""

    __tablename__ = "outbox_events"
    __table_args__ = (
        CheckConstraint("status IN ('pending', 'published')", name="status_valid"),
        Index(
            "ix_outbox_events_pending",
            "next_attempt_at",
            postgresql_where=text("status = 'pending'"),
        ),
        Index(
            "ix_outbox_events_user_pending",
            "user_key",
            "sequence",
            postgresql_where=text("status = 'pending'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)  # = envelope event_id
    # Insertion order; events are published in this order.
    sequence: Mapped[int] = mapped_column(BigInteger, Identity(always=True), nullable=False)
    event_type: Mapped[str] = mapped_column(String(100), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(String(128), nullable=False)
    user_key: Mapped[str] = mapped_column(String(160), nullable=False)
    schema_version: Mapped[int] = mapped_column(Integer, nullable=False)
    envelope: Mapped[dict] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    last_error: Mapped[str | None] = mapped_column(Text)
