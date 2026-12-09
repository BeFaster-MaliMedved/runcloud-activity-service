"""Transactional outbox: events are inserted in the same DB transaction as the change.

The worker's publisher sends them to Kafka later (at-least-once). Envelope format: the shared
RunCloud event envelope v1 (runcloud-infrastructure/contracts, docs/events/activity-events.md).
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy.orm import Session

from app.core.config import SERVICE_NAME
from app.db.models import OutboxEvent, RunningActivity, SyncJob

ENVELOPE_VERSION = 1

ACTIVITY_IMPORTED = "activity.imported"
ACTIVITY_UPDATED = "activity.updated"
ACTIVITY_DELETED = "activity.deleted"
SYNC_COMPLETED = "activity.sync.completed"
SYNC_FAILED = "activity.sync.failed"


def add_event(
    session: Session,
    *,
    event_type: str,
    aggregate_id: str,
    user_key: str,
    payload: dict[str, Any],
    correlation_id: str,
    schema_version: int = 1,
) -> OutboxEvent:
    event_id = uuid.uuid4()
    envelope = {
        "envelope_version": ENVELOPE_VERSION,
        "event_id": str(event_id),
        "event_type": event_type,
        "schema_version": schema_version,
        "occurred_at": datetime.now(UTC).isoformat(),
        "producer": SERVICE_NAME,
        "correlation_id": correlation_id[:128] or str(event_id),
        "causation_id": None,
        "user_id": user_key,
        "aggregate_id": aggregate_id,
        "payload": payload,
    }
    event = OutboxEvent(
        id=event_id,
        event_type=event_type,
        aggregate_id=aggregate_id,
        user_key=user_key,
        schema_version=schema_version,
        envelope=envelope,
        status="pending",
    )
    session.add(event)
    return event


def activity_summary(activity: RunningActivity) -> dict[str, Any]:
    """Normalized metrics for downstream services. No name, location or credentials."""
    return {
        "activity_id": str(activity.id),
        "source": activity.source,
        "external_id": activity.external_id,
        "activity_type": activity.activity_type,
        "start_time": activity.start_time.astimezone(UTC).isoformat(),
        "local_date": activity.local_date.isoformat(),
        "utc_offset_minutes": activity.utc_offset_minutes,
        "distance_m": activity.distance_m,
        "moving_duration_s": activity.moving_duration_s,
        "elapsed_duration_s": activity.elapsed_duration_s,
        "average_pace_s_per_km": activity.average_pace_s_per_km,
        "average_heart_rate": activity.average_heart_rate,
        "max_heart_rate": activity.max_heart_rate,
        "elevation_gain_m": activity.elevation_gain_m,
        "calories": activity.calories,
    }


def sync_payload(job: SyncJob, **extra: Any) -> dict[str, Any]:
    return {
        "job_id": str(job.id),
        "provider": job.provider,
        "sync_type": job.sync_type,
        "range_start": job.range_start.isoformat(),
        "range_end": job.range_end.isoformat(),
        "fetched": job.fetched_count,
        "imported": job.imported_count,
        "updated": job.updated_count,
        "skipped": job.skipped_count,
        "deleted": job.deleted_count,
        **extra,
    }
