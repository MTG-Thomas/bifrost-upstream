"""Retain prior failed attempts on the shared platform job."""

import sqlalchemy as sa
from alembic import op

revision = "20261129_platform_job_attempts"
down_revision = "20261123_merge_cf_identity"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("platform_jobs", sa.Column("prior_attempt_failures", sa.JSON(), nullable=True))


def downgrade() -> None:
    op.drop_column("platform_jobs", "prior_attempt_failures")
