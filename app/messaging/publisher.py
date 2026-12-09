"""Outbox publisher: pending outbox rows -> Kafka, marked published only after broker ack.

Delivery is at least once: if the process dies between the broker ack and the commit, the event
is sent again. Consumers deduplicate on `event_id`.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from app.db.models import OutboxEvent

logger = logging.getLogger(__name__)
MAX_BACKOFF_SECONDS = 300


class EventProducer(Protocol):
    """The subset of confluent_kafka.Producer used here (a fake in tests)."""

    def produce(
        self,
        topic: str,
        value: bytes,
        key: bytes,
        headers: list[tuple[str, bytes]],
        on_delivery: Callable[[Any, Any], None],
    ) -> None: ...

    def flush(self, timeout: float) -> int: ...


def create_kafka_producer(bootstrap_servers: str) -> EventProducer:
    from confluent_kafka import Producer

    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "activity-service-outbox",
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 15000,
            "socket.timeout.ms": 10000,
        }
    )


def publish_pending(
    session_factory: sessionmaker[Session],
    producer: EventProducer,
    topic: str,
    batch_size: int,
    flush_timeout: float = 20.0,
) -> tuple[int, int]:
    """Publish one batch. Returns (published, failed)."""
    with session_factory() as session:
        rows = session.scalars(
            select(OutboxEvent)
            .where(
                OutboxEvent.status == "pending", OutboxEvent.next_attempt_at <= datetime.now(UTC)
            )
            .order_by(OutboxEvent.created_at, OutboxEvent.id)
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        ).all()
        if not rows:
            return 0, 0

        outcome: dict[str, str | None] = {}

        def delivered(error: Any, message: Any) -> None:
            event_id = (
                dict(message.headers() or []).get("event_id", b"").decode() if message else ""
            )
            outcome[event_id] = str(error) if error is not None else None

        for row in rows:
            producer.produce(
                topic,
                value=json.dumps(row.envelope, separators=(",", ":")).encode(),
                # Keyed by user: all events of one user land on one partition, in order.
                key=row.user_key.encode(),
                headers=[
                    ("event_id", str(row.id).encode()),
                    ("event_type", row.event_type.encode()),
                    ("schema_version", str(row.schema_version).encode()),
                ],
                on_delivery=delivered,
            )
        producer.flush(flush_timeout)

        now = datetime.now(UTC)
        published = failed = 0
        for row in rows:
            key = str(row.id)
            if key in outcome and outcome[key] is None:
                row.status = "published"
                row.published_at = now
                published += 1
            else:
                row.attempts += 1
                row.last_error = (outcome.get(key) or "no broker acknowledgement")[:1000]
                row.next_attempt_at = now + timedelta(
                    seconds=min(2**row.attempts, MAX_BACKOFF_SECONDS)
                )
                failed += 1
        session.commit()
    if failed:
        logger.warning("Outbox: %d event(s) not acknowledged by Kafka; will retry", failed)
    return published, failed
