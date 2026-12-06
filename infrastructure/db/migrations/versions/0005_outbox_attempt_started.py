from alembic import op
import sqlalchemy as sa

revision = "0005_outbox_attempt_started"
down_revision = "0004_outbox_first_attempt"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "notification_outbox",
        sa.Column("attempt_started_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.execute(
        "UPDATE notification_outbox "
        "SET attempt_started_at = COALESCE(first_attempt_at, now()) "
        "WHERE status = 'sending'"
    )


def downgrade() -> None:
    op.drop_column("notification_outbox", "attempt_started_at")