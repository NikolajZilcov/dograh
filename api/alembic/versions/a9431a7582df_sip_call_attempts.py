"""Fenced SIP calls and terminal reporting queue."""

import sqlalchemy as sa
from alembic import op

revision = "a9431a7582df"
down_revision = "b948ac71f2ce"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "sip_call_attempts",
        sa.Column("id", sa.String(96), primary_key=True),
        sa.Column(
            "workflow_run_id",
            sa.Integer,
            sa.ForeignKey("workflow_runs.id", ondelete="CASCADE"),
            nullable=False,
            unique=True,
        ),
        sa.Column("queued_run_id", sa.Integer, unique=True),
        sa.Column("organization_id", sa.Integer, nullable=False),
        sa.Column("telephony_configuration_id", sa.Integer, nullable=False),
        sa.Column("direction", sa.String(12), nullable=False),
        sa.Column("from_number", sa.String(16), nullable=False),
        sa.Column("to_number", sa.String(16), nullable=False),
        sa.Column("state", sa.String(16), nullable=False),
        sa.Column("worker_id", sa.String(32)),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True)),
        sa.Column("dial_before", sa.DateTime(timezone=True)),
        sa.Column(
            "cancel_requested",
            sa.Boolean,
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column("sip_call_id", sa.String),
        sa.Column("sip_status", sa.Integer),
        sa.Column("end_reason", sa.String(48)),
        sa.Column("connected_at", sa.DateTime(timezone=True)),
        sa.Column("ended_at", sa.DateTime(timezone=True)),
        sa.Column("report_after", sa.DateTime(timezone=True)),
        sa.Column("reported_at", sa.DateTime(timezone=True)),
    )
    op.create_index(
        "ix_sip_queue",
        "sip_call_attempts",
        ["dial_before"],
        postgresql_where=sa.text("state = 'queued'"),
    )
    op.create_index(
        "ix_sip_lease",
        "sip_call_attempts",
        ["lease_expires_at"],
        postgresql_where=sa.text("state IN ('ringing','dialing','connected')"),
    )
    op.create_index(
        "ix_sip_report",
        "sip_call_attempts",
        ["report_after"],
        postgresql_where=sa.text("state = 'ended' AND reported_at IS NULL"),
    )


def downgrade():
    op.drop_table("sip_call_attempts")
