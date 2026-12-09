"""Activity Service worker process (same image as the API, separate container):

    python -m app.worker

Loops until SIGTERM/SIGINT:
1. recover sync jobs whose lease expired (worker crash or restart),
2. claim queued/retry-pending jobs and run them, at most SYNC_CONCURRENCY at a time,
3. publish pending outbox events to Kafka.

Several worker replicas can run safely: jobs and outbox rows are claimed with
SELECT ... FOR UPDATE SKIP LOCKED.
"""

from __future__ import annotations

import logging
import signal
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path

import httpx

from app.core.config import Settings, get_settings
from app.core.crypto import CredentialCipher
from app.core.logging import configure_logging
from app.db.session import create_db_engine, create_session_factory
from app.messaging.publisher import EventProducer, create_kafka_producer, publish_pending
from app.providers import build_providers
from app.services import sync

logger = logging.getLogger("app.worker")

# Touched after every successful iteration; the container health check reads its age.
HEARTBEAT_FILE = Path("/tmp/activity-worker-heartbeat")
HEARTBEAT_MAX_AGE_SECONDS = 60


def heartbeat_is_fresh(path: Path = HEARTBEAT_FILE) -> bool:
    try:
        return time.time() - path.stat().st_mtime < HEARTBEAT_MAX_AGE_SECONDS
    except OSError:
        return False


class Worker:
    def __init__(self, settings: Settings, producer: EventProducer | None = None) -> None:
        self.settings = settings
        self.engine = create_db_engine(settings)
        self.session_factory = create_session_factory(self.engine)
        self.http = httpx.Client(timeout=settings.garmin_http_timeout_seconds)
        self.providers = build_providers(settings, self.http)
        self.cipher = CredentialCipher(settings.encryption_keys)
        self.producer = producer
        self.stopping = threading.Event()
        self.pool = ThreadPoolExecutor(
            max_workers=settings.sync_concurrency, thread_name_prefix="sync"
        )
        self.running: set[Future] = set()

    def _producer(self) -> EventProducer:
        if self.producer is None:
            self.producer = create_kafka_producer(self.settings.kafka_bootstrap_servers)
        return self.producer

    def _run_job(self, job_id) -> None:
        with self.session_factory() as session:
            sync.run_job(session, self.settings, job_id, self.providers, self.cipher)

    def tick(self) -> None:
        """One iteration (also used by tests)."""
        with self.session_factory() as session:
            sync.recover_expired(session, self.settings)
        self.running = {f for f in self.running if not f.done()}
        while len(self.running) < self.settings.sync_concurrency:
            with self.session_factory() as session:
                job_id = sync.claim_next(session, self.settings)
            if job_id is None:
                break
            self.running.add(self.pool.submit(self._run_job, job_id))
        try:
            publish_pending(
                self.session_factory,
                self._producer(),
                self.settings.kafka_activities_topic,
                self.settings.outbox_batch_size,
            )
        except Exception:
            logger.exception("Outbox publishing failed; events remain pending")

    def run_forever(self) -> None:
        logger.info(
            "Worker started (concurrency=%d, topic=%s)",
            self.settings.sync_concurrency,
            self.settings.kafka_activities_topic,
        )
        while not self.stopping.is_set():
            try:
                self.tick()
                HEARTBEAT_FILE.touch()
            except Exception:
                logger.exception("Worker iteration failed; retrying")
            self.stopping.wait(self.settings.worker_poll_seconds)
        self.close()

    def close(self) -> None:
        logger.info("Worker stopping: waiting for running jobs")
        self.pool.shutdown(wait=True)
        if self.producer is not None:
            self.producer.flush(10)
        self.http.close()
        self.engine.dispose()


def main() -> None:
    import sys

    if sys.argv[1:] == ["--healthcheck"]:
        raise SystemExit(0 if heartbeat_is_fresh() else 1)
    settings = get_settings()
    configure_logging(settings.log_level)
    worker = Worker(settings)

    def stop(signum: int, _frame: object) -> None:
        logger.info("Received signal %d", signum)
        worker.stopping.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    worker.run_forever()


if __name__ == "__main__":
    main()
