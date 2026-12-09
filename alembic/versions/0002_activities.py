"""Garmin connections, running activities, synchronization jobs and the transactional outbox.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-09
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _timestamps() -> list[sa.Column]:
    return [
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
    ]


def upgrade() -> None:
    op.create_table(
        "garmin_connections",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("user_key", sa.String(160), nullable=False),
        sa.Column("provider", sa.String(32), nullable=False),
        sa.Column("external_account_id", sa.String(128)),
        sa.Column("encrypted_credentials", sa.LargeBinary(), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("last_successful_sync_at", sa.DateTime(timezone=True)),
        sa.Column("last_sync_attempt_at", sa.DateTime(timezone=True)),
        sa.Column("last_error", sa.String(500)),
        *_timestamps(),
        sa.PrimaryKeyConstraint("id", name="pk_garmin_connections"),
        sa.UniqueConstraint("user_key", name="uq_garmin_connections_user_key"),
        sa.CheckConstraint(
            "provider IN ('garmin_personal', 'demo')", name="ck_garmin_connections_provider_valid"
        ),
        sa.CheckConstraint(
            "status IN ('connected', 'error', 'reauthorization_required')",
            name="ck_garmin_connections_status_valid",
        ),
    )

    op.create_table(
        "running_activities",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("user_key", sa.String(160), nullable=False),
        sa.Column("source", sa.String(16), nullable=False),
        sa.Column("external_id", sa.String(64)),
        sa.Column("name", sa.String(200)),
        sa.Column("activity_type", sa.String(64), nullable=False),
        sa.Column("start_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("local_start_time", sa.DateTime(timezone=False), nullable=False),
        sa.Column("local_date", sa.Date(), nullable=False),
        sa.Column("utc_offset_minutes", sa.Integer(), nullable=False),
        sa.Column("distance_m", sa.Float(), nullable=False),
        sa.Column("moving_duration_s", sa.Float()),
        sa.Column("elapsed_duration_s", sa.Float(), nullable=False),
        sa.Column("average_pace_s_per_km", sa.Float()),
        sa.Column("average_heart_rate", sa.Integer()),
        sa.Column("max_heart_rate", sa.Integer()),
        sa.Column("elevation_gain_m", sa.Float()),
        sa.Column("calories", sa.Float()),
        *_timestamps(),
        sa.PrimaryKeyConstraint("id", name="pk_running_activities"),
        sa.CheckConstraint(
            "source IN ('garmin', 'manual', 'demo')", name="ck_running_activities_source_valid"
        ),
        sa.CheckConstraint(
            "(source = 'manual') = (external_id IS NULL)",
            name="ck_running_activities_external_id_matches_source",
        ),
        sa.CheckConstraint(
            "distance_m >= 0 AND distance_m <= 1000000", name="ck_running_activities_distance_valid"
        ),
        sa.CheckConstraint(
            "elapsed_duration_s > 0 AND elapsed_duration_s <= 604800",
            name="ck_running_activities_elapsed_valid",
        ),
        sa.CheckConstraint(
            "moving_duration_s IS NULL OR (moving_duration_s > 0 AND moving_duration_s <= 604800)",
            name="ck_running_activities_moving_valid",
        ),
        sa.CheckConstraint(
            "average_heart_rate IS NULL OR average_heart_rate BETWEEN 25 AND 250",
            name="ck_running_activities_avg_hr_valid",
        ),
        sa.CheckConstraint(
            "max_heart_rate IS NULL OR max_heart_rate BETWEEN 25 AND 250",
            name="ck_running_activities_max_hr_valid",
        ),
        sa.CheckConstraint(
            "utc_offset_minutes BETWEEN -840 AND 840", name="ck_running_activities_utc_offset_valid"
        ),
    )
    op.create_index(
        "uq_running_activities_external",
        "running_activities",
        ["user_key", "source", "external_id"],
        unique=True,
        postgresql_where=sa.text("external_id IS NOT NULL"),
    )
    op.create_index(
        "ix_running_activities_user_start", "running_activities", ["user_key", "start_time"]
    )

    op.create_table(
        "sync_jobs",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("user_key", sa.String(160), nullable=False),
        sa.Column("connection_id", sa.Uuid()),
        sa.Column("provider", sa.String(32), nullable=False),
        sa.Column("sync_type", sa.String(16), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("range_start", sa.Date(), nullable=False),
        sa.Column("range_end", sa.Date(), nullable=False),
        sa.Column("fetched_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("imported_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("updated_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("skipped_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("error_summary", sa.String(500)),
        sa.Column("retry_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("locked_until", sa.DateTime(timezone=True)),
        sa.Column("started_at", sa.DateTime(timezone=True)),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("correlation_id", sa.String(128), nullable=False),
        *_timestamps(),
        sa.PrimaryKeyConstraint("id", name="pk_sync_jobs"),
        sa.ForeignKeyConstraint(
            ["connection_id"],
            ["garmin_connections.id"],
            name="fk_sync_jobs_connection_id_garmin_connections",
            ondelete="SET NULL",
        ),
        sa.CheckConstraint(
            "status IN ('queued', 'running', 'completed', 'failed', 'retry_pending')",
            name="ck_sync_jobs_status_valid",
        ),
        sa.CheckConstraint(
            "sync_type IN ('initial', 'manual', 'scheduled')", name="ck_sync_jobs_sync_type_valid"
        ),
        sa.CheckConstraint("range_end >= range_start", name="ck_sync_jobs_range_valid"),
    )
    op.create_index(
        "uq_sync_jobs_one_active_per_connection",
        "sync_jobs",
        ["connection_id"],
        unique=True,
        postgresql_where=sa.text("status IN ('queued', 'running', 'retry_pending')"),
    )
    op.create_index("ix_sync_jobs_user_created", "sync_jobs", ["user_key", "created_at"])
    op.create_index("ix_sync_jobs_claimable", "sync_jobs", ["status", "next_attempt_at"])

    op.create_table(
        "outbox_events",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("event_type", sa.String(100), nullable=False),
        sa.Column("aggregate_id", sa.String(128), nullable=False),
        sa.Column("user_key", sa.String(160), nullable=False),
        sa.Column("schema_version", sa.Integer(), nullable=False),
        sa.Column("envelope", postgresql.JSONB(), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("published_at", sa.DateTime(timezone=True)),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("last_error", sa.Text()),
        sa.PrimaryKeyConstraint("id", name="pk_outbox_events"),
        sa.CheckConstraint(
            "status IN ('pending', 'published')", name="ck_outbox_events_status_valid"
        ),
    )
    op.create_index(
        "ix_outbox_events_pending",
        "outbox_events",
        ["next_attempt_at"],
        postgresql_where=sa.text("status = 'pending'"),
    )


def downgrade() -> None:
    op.drop_index("ix_outbox_events_pending", table_name="outbox_events")
    op.drop_table("outbox_events")
    op.drop_index("ix_sync_jobs_claimable", table_name="sync_jobs")
    op.drop_index("ix_sync_jobs_user_created", table_name="sync_jobs")
    op.drop_index("uq_sync_jobs_one_active_per_connection", table_name="sync_jobs")
    op.drop_table("sync_jobs")
    op.drop_index("ix_running_activities_user_start", table_name="running_activities")
    op.drop_index("uq_running_activities_external", table_name="running_activities")
    op.drop_table("running_activities")
    op.drop_table("garmin_connections")
