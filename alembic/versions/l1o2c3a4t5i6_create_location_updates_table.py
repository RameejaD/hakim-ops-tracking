"""create location_updates table

Revision ID: l1o2c3a4t5i6
Revises: o1p2s3t4r5k6
Create Date: 2025-12-02 16:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
import geoalchemy2

# revision identifiers, used by Alembic.
revision: str = 'l1o2c3a4t5i6'
down_revision: Union[str, None] = 'o1p2s3t4r5k6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Create location_updates table for real-time GPS tracking
    op.create_table(
        'location_updates',
        sa.Column('update_id', postgresql.UUID(as_uuid=True), primary_key=True, server_default=sa.text('gen_random_uuid()')),
        sa.Column('booking_id', postgresql.UUID(as_uuid=True), nullable=False, comment='Reference to active booking'),
        sa.Column('driver_id', postgresql.UUID(as_uuid=True), nullable=False, comment='Driver/technician ID'),
        sa.Column('location', geoalchemy2.Geometry(geometry_type='POINT', srid=4326), nullable=False, comment='GPS coordinates'),
        sa.Column('latitude', sa.DECIMAL(10, 8), nullable=False, comment='Latitude coordinate'),
        sa.Column('longitude', sa.DECIMAL(11, 8), nullable=False, comment='Longitude coordinate'),
        sa.Column('accuracy', sa.DECIMAL(8, 2), nullable=True, comment='Location accuracy in meters'),
        sa.Column('speed', sa.DECIMAL(6, 2), nullable=True, comment='Speed in km/h'),
        sa.Column('heading', sa.DECIMAL(5, 2), nullable=True, comment='Direction heading in degrees'),
        sa.Column('distance_to_destination', sa.DECIMAL(8, 2), nullable=True, comment='Distance to destination in km'),
        sa.Column('eta_minutes', sa.Integer, nullable=True, comment='ETA in minutes'),
        sa.Column('is_moving', sa.Boolean, nullable=False, server_default='true', comment='Whether vehicle is moving'),
        sa.Column('timestamp', sa.DateTime(timezone=True), nullable=False, server_default=sa.text('NOW()'), comment='Location update timestamp'),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.text('NOW()'), comment='Record creation timestamp'),
    )

    # Create indexes for efficient querying
    op.create_index('idx_location_updates_update_id', 'location_updates', ['update_id'], if_not_exists=True)
    op.create_index('idx_location_updates_booking_id', 'location_updates', ['booking_id'], if_not_exists=True)
    op.create_index('idx_location_updates_driver_id', 'location_updates', ['driver_id'], if_not_exists=True)
    op.create_index('idx_location_updates_timestamp', 'location_updates', ['timestamp'], if_not_exists=True)
    op.create_index('idx_location_updates_booking_timestamp', 'location_updates', ['booking_id', 'timestamp'], if_not_exists=True)
    op.create_index('idx_location_updates_driver_timestamp', 'location_updates', ['driver_id', 'timestamp'], if_not_exists=True)

    # Create spatial index for location queries
    op.create_index(
        'idx_location_updates_location',
        'location_updates',
        ['location'],
        postgresql_using='gist',
        if_not_exists=True
    )


def downgrade() -> None:
    # Drop indexes
    op.drop_index('idx_location_updates_location', table_name='location_updates')
    op.drop_index('idx_location_updates_driver_timestamp', table_name='location_updates')
    op.drop_index('idx_location_updates_booking_timestamp', table_name='location_updates')
    op.drop_index('idx_location_updates_timestamp', table_name='location_updates')
    op.drop_index('idx_location_updates_driver_id', table_name='location_updates')
    op.drop_index('idx_location_updates_booking_id', table_name='location_updates')
    op.drop_index('idx_location_updates_update_id', table_name='location_updates')

    # Drop table
    op.drop_table('location_updates')
