"""make booking_id optional in location_updates

Revision ID: n1o2b3o4o5k6
Revises: m1a2k3e4l5o6
Create Date: 2025-12-16 15:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = 'n1o2b3o4o5k6'
down_revision: Union[str, None] = 'm1a2k3e4l5o6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Make booking_id nullable to support idle driver location tracking"""
    op.alter_column(
        'location_updates',
        'booking_id',
        existing_type=postgresql.UUID(),
        nullable=True,
    )


def downgrade() -> None:
    """Revert booking_id to NOT NULL"""
    # Delete any records with NULL booking_id before reverting
    op.execute("DELETE FROM location_updates WHERE booking_id IS NULL")

    op.alter_column(
        'location_updates',
        'booking_id',
        existing_type=postgresql.UUID(),
        nullable=False,
    )
