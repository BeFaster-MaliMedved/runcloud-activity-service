"""Durable synchronization jobs.

Lifecycle: queued -> running -> completed | failed, with running -> retry_pending -> running for
transient failures. Jobs are rows in sync_jobs (persisted before execution). Workers claim them
with SELECT ... FOR UPDATE SKIP LOCKED and hold a lease (locked_until). A job whose lease expired
(worker crash or restart) is recovered and retried. One active job per connection is enforced by
a partial unique index.
"""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.core.crypto import CredentialCipher, CredentialDecryptionError
from app.core.errors import ServiceError
from app.db.models import ACTIVE_JOB_STATUSES, GarminConnection, RunningActivity, SyncJob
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
class JobLost(Exception):
    """The job no longer belongs to this worker (lease taken over, or cancelled by disconnect)."""


def recover_expired(session: Session, settings: Settings) -> int:
    """Jobs whose worker died mid-run (lease expired) are retried, or failed after max retries.

    Clearing the lease token means the old worker, if it is merely slow rather than dead, can no
    longer write anything for this job.
    """
    expired = session.scalars(
        select(SyncJob)
        .where(SyncJob.status == "running", SyncJob.locked_until < utc_now())
        .with_for_update(skip_locked=True)
    ).all()
    for job in expired:
        job.lease_token = None
        if job.retry_count >= settings.sync_max_retries:
            connection = (
                session.get(GarminConnection, job.connection_id) if job.connection_id else None
            )
            _write_failure(session, job, connection, "Interrupted too many times.", "interrupted")
        else:
            job.status = "retry_pending"
            job.retry_count += 1
            job.locked_until = None
            job.next_attempt_at = utc_now()
            job.error_summary = "Interrupted (worker restart or timeout); retrying."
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
            lease_token=uuid.uuid4(),
            locked_until=utc_now() + timedelta(seconds=settings.sync_lease_seconds),
            started_at=utc_now(),
            error_summary=None,
        )
        .returning(SyncJob.id)
    ).scalar_one_or_none()
    session.commit()
    return job_id


def _lock_owned(
    session: Session, settings: Settings, job_id: uuid.UUID, token: uuid.UUID
) -> SyncJob:
    """Lock the job row for this transaction if this worker still owns it; extend the lease.

    Every write transaction of a running job starts here, so ownership cannot change while the
    transaction writes (the row is locked and the lease was just extended).
    """
    job = session.scalars(
        select(SyncJob)
        .where(SyncJob.id == job_id, SyncJob.lease_token == token, SyncJob.status == "running")
        .with_for_update()
        .execution_options(populate_existing=True)
    ).one_or_none()
    if job is None:
        raise JobLost(str(job_id))
    job.locked_until = utc_now() + timedelta(seconds=settings.sync_lease_seconds)
    return job


@dataclass
class _Counts:
    fetched: int = 0
    imported: int = 0
    updated: int = 0
    skipped: int = 0
    deleted: int = 0


def run_job(
    session: Session,
    settings: Settings,
    job_id: uuid.UUID,
    providers: dict[str, ActivityProvider],
    cipher: CredentialCipher,
) -> str:
    """Execute a claimed job to completion, retry scheduling or failure. Returns final status
    ("lost" if another worker took the job over or it was cancelled meanwhile)."""
    job = session.get_one(SyncJob, job_id, populate_existing=True)
    if job.status != "running" or job.lease_token is None:
        return job.status
    token = job.lease_token
    try:
        return _run_owned(session, settings, job_id, token, providers, cipher)
    except JobLost:
        session.rollback()
        logger.warning("Sync job %s is no longer owned by this worker; stopped", job_id)
        return "lost"


def _run_owned(session, settings, job_id, token, providers, cipher) -> str:
    job = _lock_owned(session, settings, job_id, token)
    connection = session.get(GarminConnection, job.connection_id) if job.connection_id else None
    if connection is None:
        return _fail(
            session, settings, job_id, token, "The data source was disconnected.", "disconnected"
        )
    provider = providers.get(connection.provider)
    if provider is None:
        return _fail(
            session, settings, job_id, token, "This data source is no longer enabled.", "disabled"
        )
    connection.last_sync_attempt_at = utc_now()
    range_start, range_end = job.range_start, job.range_end
    encrypted = connection.encrypted_credentials
    session.commit()
    attempt_started = utc_now()
    renew_every = settings.sync_lease_seconds / 3
    last_renewal = time.monotonic()

    counts = _Counts()
    seen: set[str] = set()
    try:
        credentials = cipher.decrypt(encrypted)
        running_keys = provider.running_type_keys(credentials)
        batch: list = []
        for raw in provider.fetch_activities(credentials, range_start, range_end):
            counts.fetched += 1
            external_id = raw.get("activityId")
            if isinstance(external_id, int | str) and not isinstance(external_id, bool):
                seen.add(str(external_id).strip()[:64])
            batch.append(raw)
            if len(batch) >= BATCH_SIZE:
                _store_batch(
                    session, settings, job_id, token, provider, running_keys, batch, counts
                )
                batch = []
                last_renewal = time.monotonic()
            elif time.monotonic() - last_renewal > renew_every:
                _lock_owned(session, settings, job_id, token)  # heartbeat during slow fetches
                session.commit()
                last_renewal = time.monotonic()
        _store_batch(session, settings, job_id, token, provider, running_keys, batch, counts)
    except JobLost:
        raise
    except InvalidCredentials as exc:
        return _fail(session, settings, job_id, token, exc.message, exc.code, reauthorize=True)
    except CredentialDecryptionError as exc:
        return _fail(
            session, settings, job_id, token, str(exc), "credentials_unreadable", reauthorize=True
        )
    except ProviderError as exc:
        if exc.retryable:
            retry_after = exc.retry_after_seconds if isinstance(exc, RateLimited) else None
            return _retry_or_fail(
                session, settings, job_id, token, exc.message, exc.code, retry_after
            )
        return _fail(session, settings, job_id, token, exc.message, exc.code)
    except Exception:
        session.rollback()
        logger.exception("Unexpected error in sync job %s", job_id)
        return _retry_or_fail(
            session, settings, job_id, token, "Unexpected internal error.", "internal_error", None
        )

    # The fetch completed (every page): the source's view of the range is complete.
    job = _lock_owned(session, settings, job_id, token)
    counts.deleted = _remove_missing(session, job, provider.source, seen, counts.fetched)
    job.deleted_count = counts.deleted
    job.status = "completed"
    job.finished_at = utc_now()
    job.locked_until = None
    job.lease_token = None
    job.error_summary = None
    connection = session.get(GarminConnection, job.connection_id) if job.connection_id else None
    if connection is not None:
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
        "Sync job %s completed: fetched=%d imported=%d updated=%d skipped=%d deleted=%d",
        job.id,
        job.fetched_count,
        job.imported_count,
        job.updated_count,
        job.skipped_count,
        job.deleted_count,
    )
    return "completed"


def _store_batch(session, settings, job_id, token, provider, running_keys, batch, counts) -> None:
    """Normalize + upsert one batch with its outbox events and progress, in one transaction."""
    job = _lock_owned(session, settings, job_id, token)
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
    session.commit()


def _remove_missing(
    session: Session, job: SyncJob, source: str, seen: set[str], fetched: int
) -> int:
    """Delete stored activities of this source in the job's range that the source no longer
    returns (deleted in Garmin, or no longer a run). Caller commits.

    Only called after a complete fetch. Safety guard: if the source returned nothing at all,
    nothing is deleted (an empty answer is more likely a glitch than every run being deleted).
    """
    stored = session.scalars(
        select(RunningActivity).where(
            RunningActivity.user_key == job.user_key,
            RunningActivity.source == source,
            RunningActivity.external_id.is_not(None),
            RunningActivity.local_date >= job.range_start,
            RunningActivity.local_date <= job.range_end,
        )
    ).all()
    missing = [activity for activity in stored if activity.external_id not in seen]
    if missing and fetched == 0:
        logger.warning(
            "Sync job %s: source returned no activities; keeping %d stored ones",
            job.id,
            len(missing),
        )
        return 0
    for activity in missing:
        events.add_event(
            session,
            event_type=events.ACTIVITY_DELETED,
            aggregate_id=str(activity.id),
            user_key=job.user_key,
            payload={
                "activity_id": str(activity.id),
                "source": activity.source,
                "external_id": activity.external_id,
                "reason": "removed_at_source",
            },
            correlation_id=job.correlation_id,
        )
        session.delete(activity)
    return len(missing)


def _retry_or_fail(session, settings, job_id, token, message, code, retry_after) -> str:
    session.rollback()
    job = _lock_owned(session, settings, job_id, token)
    if job.retry_count >= settings.sync_max_retries:
        return _fail(
            session,
            settings,
            job_id,
            token,
            f"{message} (gave up after {job.retry_count} retries)",
            code,
        )
    delay = retry_after or settings.sync_retry_base_seconds * 2**job.retry_count
    job.status = "retry_pending"
    job.retry_count += 1
    job.locked_until = None
    job.lease_token = None
    job.next_attempt_at = utc_now() + timedelta(seconds=delay)
    job.error_summary = f"{message} Retrying."[:500]
    connection = session.get(GarminConnection, job.connection_id) if job.connection_id else None
    if connection is not None:
        connection.last_error = message[:500]
    session.commit()
    logger.warning("Sync job %s will be retried in %ss (%s)", job.id, int(delay), code)
    return "retry_pending"


def _fail(session, settings, job_id, token, message, code, *, reauthorize=False) -> str:
    session.rollback()
    job = _lock_owned(session, settings, job_id, token)
    connection = session.get(GarminConnection, job.connection_id) if job.connection_id else None
    if connection is not None and reauthorize:
        connection.status = "reauthorization_required"
    _write_failure(session, job, connection, message, code)
    session.commit()
    return "failed"


def _write_failure(session, job, connection, message, code) -> None:
    """Mark the job failed and queue activity.sync.failed. Caller commits."""
    job.status = "failed"
    job.finished_at = utc_now()
    job.locked_until = None
    job.lease_token = None
    job.error_summary = message[:500]
    if connection is not None:
        connection.last_error = message[:500]
        if connection.status == "connected":
            connection.status = "error"
    events.add_event(
        session,
        event_type=events.SYNC_FAILED,
        aggregate_id=str(job.id),
        user_key=job.user_key,
        payload=events.sync_payload(job, error_code=code, error_summary=message[:500]),
        correlation_id=job.correlation_id,
    )
    logger.warning("Sync job %s failed (%s)", job.id, code)
