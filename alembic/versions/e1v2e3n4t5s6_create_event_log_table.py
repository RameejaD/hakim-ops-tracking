"""create event_log table for event persistence

Revision ID: e1v2e3n4t5s6
Revises: n1o2b3o4o5k6
Create Date: 2024-12-09 09:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = 'e1v2e3n4t5s6'
down_revision: Union[str, None] = 'n1o2b3o4o5k6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create event_log table for persistent event storage."""

    # Check if table already exists (idempotent migration for shared database)
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    existing_tables = inspector.get_table_names()

    if 'event_log' in existing_tables:
        # Table already exists (likely created by booking-engagement service)
        # Just ensure indexes exist
        existing_indexes = [idx['name'] for idx in inspector.get_indexes('event_log')]

        if 'idx_event_log_booking_created' not in existing_indexes:
            op.create_index('idx_event_log_booking_created', 'event_log', ['booking_id', 'created_at'], unique=False)
        if 'idx_event_log_type_created' not in existing_indexes:
            op.create_index('idx_event_log_type_created', 'event_log', ['event_type', 'created_at'], unique=False)
        if 'idx_event_log_actor_created' not in existing_indexes:
            op.create_index('idx_event_log_actor_created', 'event_log', ['actor_id', 'created_at'], unique=False)
        if 'idx_event_log_dispatch' not in existing_indexes:
            op.create_index('idx_event_log_dispatch', 'event_log', ['dispatch_id', 'created_at'], unique=False)
        if 'idx_event_log_dedup' not in existing_indexes:
            op.create_index('idx_event_log_dedup', 'event_log', ['deduplication_id'], unique=True, postgresql_where=sa.text('deduplication_id IS NOT NULL'))
        return

    # Create event_log table
    op.create_table(
        'event_log',
        sa.Column('event_id', postgresql.UUID(as_uuid=True), primary_key=True, server_default=sa.text('gen_random_uuid()'), comment='Unique event ID'),
        sa.Column('event_type', sa.String(100), nullable=False, index=True, comment='Event type (e.g., dispatch.accepted, booking.created)'),

        # Event metadata
        sa.Column('booking_id', postgresql.UUID(as_uuid=True), nullable=True, index=True, comment='Related booking ID'),
        sa.Column('dispatch_id', postgresql.UUID(as_uuid=True), nullable=True, index=True, comment='Related dispatch ID'),
        sa.Column('actor_id', postgresql.UUID(as_uuid=True), nullable=True, index=True, comment='User/entity that triggered the event'),
        sa.Column('actor_role', sa.String(50), nullable=True, comment='Role of the actor (driver, customer, admin, system)'),

        # Event payload
        sa.Column('event_data', postgresql.JSONB, nullable=False, comment='Event payload data'),

        # Target audiences and delivery tracking
        sa.Column('target_rooms', postgresql.JSONB, nullable=False, server_default='[]', comment='WebSocket rooms this event targets (e.g., ["driver:uuid", "customer:uuid", "admin:dashboard"])'),
        sa.Column('delivered_to_websocket', postgresql.JSONB, nullable=False, server_default='[]', comment='Rooms that received event via WebSocket'),
        sa.Column('delivered_to_sqs', postgresql.JSONB, nullable=False, server_default='[]', comment='Users/rooms that received event via SQS'),

        # Deduplication
        sa.Column('deduplication_id', sa.String(64), nullable=True, index=True, comment='SHA256 hash for deduplication'),

        # Timestamps
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now(), index=True, comment='When event was created'),
        sa.Column('expires_at', sa.DateTime(timezone=True), nullable=True, comment='When event expires (for auto-cleanup)'),

        # Service source
        sa.Column('service_source', sa.String(50), nullable=True, server_default='booking-engagement', comment='Which service created this event'),
    )

    # Create indexes for efficient querying
    op.create_index('idx_event_log_booking_created', 'event_log', ['booking_id', 'created_at'], unique=False)
    op.create_index('idx_event_log_type_created', 'event_log', ['event_type', 'created_at'], unique=False)
    op.create_index('idx_event_log_actor_created', 'event_log', ['actor_id', 'created_at'], unique=False)
    op.create_index('idx_event_log_dispatch', 'event_log', ['dispatch_id', 'created_at'], unique=False)

    # Create unique index for deduplication (prevent duplicate events)
    op.create_index('idx_event_log_dedup', 'event_log', ['deduplication_id'], unique=True, postgresql_where=sa.text('deduplication_id IS NOT NULL'))

    # Add comment to table
    op.execute("COMMENT ON TABLE event_log IS 'Persistent storage for all booking/dispatch events for offline sync and audit trail'")


def downgrade() -> None:
    """Drop event_log table."""
    # Check if table exists before dropping (idempotent)
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    existing_tables = inspector.get_table_names()

    if 'event_log' not in existing_tables:
        return

    # Drop indexes if they exist
    existing_indexes = [idx['name'] for idx in inspector.get_indexes('event_log')]

    if 'idx_event_log_dedup' in existing_indexes:
        op.drop_index('idx_event_log_dedup', table_name='event_log')
    if 'idx_event_log_dispatch' in existing_indexes:
        op.drop_index('idx_event_log_dispatch', table_name='event_log')
    if 'idx_event_log_actor_created' in existing_indexes:
        op.drop_index('idx_event_log_actor_created', table_name='event_log')
    if 'idx_event_log_type_created' in existing_indexes:
        op.drop_index('idx_event_log_type_created', table_name='event_log')
    if 'idx_event_log_booking_created' in existing_indexes:
        op.drop_index('idx_event_log_booking_created', table_name='event_log')

    # Note: We don't drop the table in downgrade if it was created by another service
    # Only drop if this service created it (which we can't determine, so we skip table drop)
    # op.drop_table('event_log')
