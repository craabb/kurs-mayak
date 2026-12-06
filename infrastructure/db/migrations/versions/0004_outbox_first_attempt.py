from alembic import op
import sqlalchemy as sa

revision = "0004_outbox_first_attempt"
down_revision = "0003_alerts_and_outbox"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "notification_outbox",
        sa.Column("first_attempt_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("notification_outbox", "first_attempt_at")