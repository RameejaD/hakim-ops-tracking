"""make location column nullable in location_updates

Revision ID: m1a2k3e4l5o6
Revises: i1n2s3p4e5c6
Create Date: 2025-12-04 10:30:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from geoalchemy2 import Geometry

# revision identifiers, used by Alembic.
revision: str = 'm1a2k3e4l5o6'
down_revision: Union[str, None] = 'i1n2s3p4e5c6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Make location column nullable to allow two-step insert-update pattern"""
    op.alter_column(
        'location_updates',
        'location',
        existing_type=Geometry(geometry_type='POINT', srid=4326),
        nullable=True,
    )


def downgrade() -> None:
    """Revert location column to NOT NULL"""
    op.alter_column(
        'location_updates',
        'location',
        existing_type=Geometry(geometry_type='POINT', srid=4326),
        nullable=False,
    )
