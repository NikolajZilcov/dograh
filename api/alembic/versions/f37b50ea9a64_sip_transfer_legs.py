"""Separate transfer reservations from primary campaign attempts."""

import sqlalchemy as sa
from alembic import op

revision = "f37b50ea9a64"
down_revision = "a9431a7582df"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "sip_transfer_legs",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column(
            "parent_id",
            sa.String(96),
            sa.ForeignKey("sip_call_attempts.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("organization_id", sa.Integer, nullable=False),
        sa.Column("telephony_configuration_id", sa.Integer, nullable=False),
        sa.Column("worker_id", sa.String(32), nullable=False),
        sa.Column("from_number", sa.String(16), nullable=False),
        sa.Column("to_number", sa.String(16), nullable=False),
        sa.Column("state", sa.String(16), nullable=False),
        sa.Column("reserved_seconds", sa.Integer, nullable=False),
        sa.Column("charged_seconds", sa.Integer),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("connected_at", sa.DateTime(timezone=True)),
        sa.Column("ended_at", sa.DateTime(timezone=True)),
        sa.Column("sip_call_id", sa.String),
        sa.Column("sip_status", sa.Integer),
        sa.Column("end_reason", sa.String(48)),
        sa.Column("reported_at", sa.DateTime(timezone=True)),
    )
    op.create_index(
        "ix_sip_transfer_parent",
        "sip_transfer_legs",
        ["parent_id"],
        unique=True,
        postgresql_where=sa.text("ended_at IS NULL"),
    )
    op.create_index(
        "ix_sip_transfer_worker",
        "sip_transfer_legs",
        ["worker_id"],
        unique=True,
        postgresql_where=sa.text("ended_at IS NULL"),
    )
    op.create_index(
        "ix_sip_transfer_budget",
        "sip_transfer_legs",
        ["telephony_configuration_id", "ended_at"],
    )
    op.create_index(
        "ix_sip_transfer_pending",
        "sip_transfer_legs",
        ["lease_expires_at"],
        postgresql_where=sa.text("reported_at IS NULL"),
    )
    op.create_index("ix_sip_transfer_history", "sip_transfer_legs", ["parent_id"])


def downgrade():
    op.drop_table("sip_transfer_legs")
