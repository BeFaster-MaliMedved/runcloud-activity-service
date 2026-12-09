"""Sync job lease tokens and deletion counts; strict outbox ordering.

- sync_jobs.lease_token: a new token per claim. A worker writes only while the job still
  carries its token, so a job taken over after a lease expiry cannot be written twice.
- sync_jobs.deleted_count: activities removed because the source no longer returns them.
- outbox_events.sequence: insertion order (created_at is the transaction start time, shared
  by every event of one transaction).

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-10
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("sync_jobs", sa.Column("lease_token", sa.Uuid()))
    op.add_column(
        "sync_jobs",
        sa.Column("deleted_count", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "outbox_events",
        sa.Column("sequence", sa.BigInteger(), sa.Identity(always=True), nullable=False),
    )
    op.create_index(
        "ix_outbox_events_user_pending",
        "outbox_events",
        ["user_key", "sequence"],
        postgresql_where=sa.text("status = 'pending'"),
    )


def downgrade() -> None:
    op.drop_index("ix_outbox_events_user_pending", table_name="outbox_events")
    op.drop_column("outbox_events", "sequence")
    op.drop_column("sync_jobs", "deleted_count")
    op.drop_column("sync_jobs", "lease_token")
