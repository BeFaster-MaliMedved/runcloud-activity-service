"""Durable synchronization jobs.

Lifecycle: queued -> running -> completed | failed, with running -> retry_pending -> running for
transient failures. Jobs are rows in sync_jobs (persisted before execution). Workers claim them
with SELECT ... FOR UPDATE SKIP LOCKED and hold a lease (locked_until). A job whose lease expired
(worker crash or restart) is recovered and retried. One active job per connection is enforced by
a partial unique index.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.core.crypto import CredentialCipher, CredentialDecryptionError
from app.core.errors import ServiceError
from app.db.models import ACTIVE_JOB_STATUSES, GarminConnection, SyncJob
from app.domain.normalization import Skipped, normalize_garmin_activity
from app.providers.base import ActivityProvider, InvalidCredentials, ProviderError, RateLimited
from app.services import activities, events

logger = logging.getLogger(__name__)
BATCH_SIZE = 50


def utc_now() -> datetime:
    return datetime.now(UTC)


# ------------------------------------------------------------------------------- requesting
def sync_range(
    settings: Settings, connection: GarminConnection, sync_type: str, today: date
) -> tuple[date, date]:
    # +1 day: users east of UTC can already have a local date of "tomorrow".
    end = today + timedelta(days=1)
    if sync_type != "initial" and connection.last_successful_sync_at is not None:
        start = connection.last_successful_sync_at.astimezone(UTC).date() - timedelta(
            days=settings.sync_overlap_days
        )
    else:
        start = today - timedelta(days=settings.sync_initial_days)
    return max(start, end - timedelta(days=settings.sync_max_range_days)), end


def active_job(session: Session, connection_id: uuid.UUID) -> SyncJob | None:
    return session.scalars(
        select(SyncJob).where(
            SyncJob.connection_id == connection_id, SyncJob.status.in_(ACTIVE_JOB_STATUSES)
        )
    ).first()


def request_sync(
    session: Session,
    settings: Settings,
    connection: GarminConnection,
    sync_type: str,
    correlation_id: str,
) -> tuple[SyncJob, bool]:
    """Queue a job, or return the active one (no duplicate jobs). Caller commits."""
    if connection.status == "reauthorization_required":
        raise ServiceError(
            409,
            "Garmin needs to be reconnected before synchronizing.",
            code="reauthorization_required",
        )
    existing = active_job(session, connection.id)
    if existing is not None:
        return existing, False
    if sync_type == "manual" and settings.manual_sync_min_interval_seconds > 0:
        last_manual = session.scalars(
            select(SyncJob.created_at)
            .where(SyncJob.connection_id == connection.id, SyncJob.sync_type == "manual")
            .order_by(SyncJob.created_at.desc())
            .limit(1)
        ).first()
        if last_manual is not None:
            wait = (
                settings.manual_sync_min_interval_seconds
                - (utc_now() - last_manual).total_seconds()
            )
            if wait > 0:
                raise ServiceError(
                    429,
                    f"Please wait {int(wait) + 1} s before synchronizing again.",
                    headers={"Retry-After": str(int(wait) + 1)},
                )
    start, end = sync_range(settings, connection, sync_type, utc_now().date())
    job = SyncJob(
        id=uuid.uuid4(),
        user_key=connection.user_key,
        connection_id=connection.id,
        provider=connection.provider,
        sync_type=sync_type,
        status="queued",
        range_start=start,
        range_end=end,
        correlation_id=correlation_id[:128],
    )
    try:
        with session.begin_nested():
            session.add(job)
    except IntegrityError:
        # A concurrent request created the active job first.
        existing = active_job(session, connection.id)
        if existing is None:
            raise
        return existing, False
    return job, True


def get_owned_job(session: Session, user_key: str, job_id: uuid.UUID) -> SyncJob:
    job = session.scalars(
        select(SyncJob).where(SyncJob.id == job_id, SyncJob.user_key == user_key)
    ).one_or_none()
    if job is None:
        raise ServiceError(404, "Synchronization job not found.")
    return job


def history(session: Session, user_key: str, limit: int) -> list[SyncJob]:
    return list(
        session.scalars(
            select(SyncJob)
            .where(SyncJob.user_key == user_key)
            .order_by(SyncJob.created_at.desc())
            .limit(limit)
        )
    )


def queue_scheduled(session: Session, settings: Settings, correlation_id: str) -> dict[str, int]:
    """Incremental jobs for every healthy connection (future Azure Function trigger)."""
    result = {"queued": 0, "already_active": 0, "skipped": 0}
    connections = session.scalars(
        select(GarminConnection).order_by(GarminConnection.created_at)
    ).all()
    for connection in connections:
        if connection.status == "reauthorization_required":
            result["skipped"] += 1
            continue
        _, created = request_sync(session, settings, connection, "scheduled", correlation_id)
        result["queued" if created else "already_active"] += 1
    session.commit()
    return result


# ------------------------------------------------------------------------------- worker side
def recover_expired(session: Session, settings: Settings) -> int:
    """Jobs whose worker died mid-run (lease expired) are retried, or failed after max retries."""
    expired = session.scalars(
        select(SyncJob)
        .where(SyncJob.status == "running", SyncJob.locked_until < utc_now())
        .with_for_update(skip_locked=True)
    ).all()
    for job in expired:
        if job.retry_count >= settings.sync_max_retries:
            _fail(session, job, None, "Interrupted too many times.", "interrupted")
        else:
            job.status = "retry_pending"
            job.retry_count += 1
            job.locked_until = None
            job.next_attempt_at = utc_now()
            job.error_summary = "Interrupted (worker restart); retrying."
            logger.warning("Recovered interrupted sync job %s", job.id)
    session.commit()
    return len(expired)


def claim_next(session: Session, settings: Settings) -> uuid.UUID | None:
    candidate = (
        select(SyncJob.id)
        .where(
            SyncJob.status.in_(("queued", "retry_pending")), SyncJob.next_attempt_at <= utc_now()
        )
        .order_by(SyncJob.next_attempt_at)
        .limit(1)
        .with_for_update(skip_locked=True)
        .scalar_subquery()
    )
    job_id = session.execute(
        update(SyncJob)
        .where(SyncJob.id == candidate)
        .values(
            status="running",
            locked_until=utc_now() + timedelta(seconds=settings.sync_lease_seconds),
            started_at=utc_now(),
            error_summary=None,
        )
        .returning(SyncJob.id)
    ).scalar_one_or_none()
    session.commit()
    return job_id


@dataclass
class _Counts:
    fetched: int = 0
    imported: int = 0
    updated: int = 0
    skipped: int = 0


def run_job(
    session: Session,
    settings: Settings,
    job_id: uuid.UUID,
    providers: dict[str, ActivityProvider],
    cipher: CredentialCipher,
) -> str:
    """Execute a claimed job to completion, retry scheduling or failure. Returns final status."""
    job = session.get_one(SyncJob, job_id)
    if job.status != "running":
        return job.status
    connection = session.get(GarminConnection, job.connection_id) if job.connection_id else None
    if connection is None:
        return _fail(session, job, None, "The data source was disconnected.", "disconnected")
    provider = providers.get(connection.provider)
    if provider is None:
        return _fail(session, job, connection, "This data source is no longer enabled.", "disabled")
    connection.last_sync_attempt_at = utc_now()
    session.commit()
    attempt_started = utc_now()

    try:
        credentials = cipher.decrypt(connection.encrypted_credentials)
        running_keys = provider.running_type_keys(credentials)
        counts = _Counts()
        batch: list = []
        for raw in provider.fetch_activities(credentials, job.range_start, job.range_end):
            counts.fetched += 1
            batch.append(raw)
            if len(batch) >= BATCH_SIZE:
                _store_batch(session, settings, job, provider, running_keys, batch, counts)
                batch = []
        if batch or counts.fetched == 0:
            _store_batch(session, settings, job, provider, running_keys, batch, counts)
    except InvalidCredentials as exc:
        connection.status = "reauthorization_required"
        return _fail(session, job, connection, exc.message, exc.code)
    except CredentialDecryptionError as exc:
        connection.status = "reauthorization_required"
        return _fail(session, job, connection, str(exc), "credentials_unreadable")
    except ProviderError as exc:
        if exc.retryable:
            retry_after = exc.retry_after_seconds if isinstance(exc, RateLimited) else None
            return _retry_or_fail(
                session, settings, job, connection, exc.message, exc.code, retry_after
            )
        return _fail(session, job, connection, exc.message, exc.code)
    except Exception:
        session.rollback()
        logger.exception("Unexpected error in sync job %s", job_id)
        job = session.get_one(SyncJob, job_id)
        connection = session.get(GarminConnection, job.connection_id) if job.connection_id else None
        return _retry_or_fail(
            session, settings, job, connection, "Unexpected internal error.", "internal_error", None
        )

    job.status = "completed"
    job.finished_at = utc_now()
    job.locked_until = None
    job.error_summary = None
    connection.status = "connected"
    connection.last_error = None
    connection.last_successful_sync_at = attempt_started
    events.add_event(
        session,
        event_type=events.SYNC_COMPLETED,
        aggregate_id=str(job.id),
        user_key=job.user_key,
        payload=events.sync_payload(job),
        correlation_id=job.correlation_id,
    )
    session.commit()
    logger.info(
        "Sync job %s completed: fetched=%d imported=%d updated=%d skipped=%d",
        job.id,
        job.fetched_count,
        job.imported_count,
        job.updated_count,
        job.skipped_count,
    )
    return "completed"


def _store_batch(session, settings, job, provider, running_keys, batch, counts) -> None:
    """Normalize + upsert one batch with its outbox events and progress, in one transaction."""
    today = utc_now().date()
    for raw in batch:
        normalized = normalize_garmin_activity(raw, running_keys, today=today)
        if isinstance(normalized, Skipped):
            counts.skipped += 1
            continue
        result = activities.upsert_imported(
            session, job.user_key, provider.source, normalized, job.correlation_id
        )
        if result == "imported":
            counts.imported += 1
        elif result == "updated":
            counts.updated += 1
        else:
            counts.skipped += 1  # unchanged duplicate
    job.fetched_count = counts.fetched
    job.imported_count = counts.imported
    job.updated_count = counts.updated
    job.skipped_count = counts.skipped
    job.locked_until = utc_now() + timedelta(seconds=settings.sync_lease_seconds)  # heartbeat
    session.commit()


def _retry_or_fail(session, settings, job, connection, message, code, retry_after) -> str:
    if job.retry_count >= settings.sync_max_retries:
        return _fail(
            session, job, connection, f"{message} (gave up after {job.retry_count} retries)", code
        )
    delay = retry_after or settings.sync_retry_base_seconds * 2**job.retry_count
    job.status = "retry_pending"
    job.retry_count += 1
    job.locked_until = None
    job.next_attempt_at = utc_now() + timedelta(seconds=delay)
    job.error_summary = f"{message} Retrying."[:500]
    if connection is not None:
        connection.last_error = message[:500]
    session.commit()
    logger.warning("Sync job %s will be retried in %ss (%s)", job.id, int(delay), code)
    return "retry_pending"


def _fail(session, job, connection, message, code) -> str:
    job.status = "failed"
    job.finished_at = utc_now()
    job.locked_until = None
    job.error_summary = message[:500]
    if connection is not None:
        connection.last_error = message[:500]
        if connection.status == "connected" and code not in ("invalid_credentials",):
            connection.status = "error"
    events.add_event(
        session,
        event_type=events.SYNC_FAILED,
        aggregate_id=str(job.id),
        user_key=job.user_key,
        payload=events.sync_payload(job, error_code=code, error_summary=message[:500]),
        correlation_id=job.correlation_id,
    )
    session.commit()
    logger.warning("Sync job %s failed (%s)", job.id, code)
    return "failed"
