"""add actor field to driver_steps

Revision ID: a1c2t3o4r5f6
Revises: e1v2e3n4t5s6
Create Date: 2026-01-23 10:00:00.000000

"""
from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision = 'a1c2t3o4r5f6'
down_revision = 'e1v2e3n4t5s6'
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Add actor field to indicate who performs the step (driver, service_center, etc.)
    op.add_column('driver_steps', sa.Column(
        'actor',
        sa.String(50),
        nullable=True,
        comment='Who performs this step: driver, service_center, customer, etc.'
    ))


def downgrade() -> None:
    # Remove actor field
    op.drop_column('driver_steps', 'actor')
