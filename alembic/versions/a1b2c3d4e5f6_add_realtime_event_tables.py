"""add_realtime_event_tables

Revision ID: a1b2c3d4e5f6
Revises: df2ec9f50964
Create Date: 2025-11-27 10:00:00.000000

"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = 'a1b2c3d4e5f6'
down_revision = 'df2ec9f50964'
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Create booking_events table
    op.create_table(
        'booking_events',
        sa.Column('event_id', postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column('booking_id', postgresql.UUID(as_uuid=True), nullable=False, comment='Reference to booking in booking-engagement service'),
        sa.Column('event_type', sa.String(100), nullable=False, comment='Event type: booking.created, driver.step_updated, etc.'),
        sa.Column('event_data', postgresql.JSONB(astext_type=sa.Text()), nullable=False, comment='Event payload as JSON'),
        sa.Column('actor_id', postgresql.UUID(as_uuid=True), nullable=False, comment='User who triggered the event'),
        sa.Column('actor_role', sa.String(50), nullable=False, comment='Role of actor: customer, driver, technician, admin'),
        sa.Column('synced_from_offline', sa.Boolean(), nullable=False, default=False, comment='Whether this event was synced from offline queue'),
        sa.Column('original_timestamp', sa.DateTime(timezone=True), nullable=True, comment='Original timestamp if synced from offline (for ordering)'),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.text('now()'), comment='Event creation timestamp'),
        sa.PrimaryKeyConstraint('event_id')
    )
    op.create_index('idx_booking_events_event_id', 'booking_events', ['event_id'])
    op.create_index('idx_booking_events_booking_id', 'booking_events', ['booking_id'])
    op.create_index('idx_booking_events_event_type', 'booking_events', ['event_type'])
    op.create_index('idx_booking_events_actor_id', 'booking_events', ['actor_id'])
    op.create_index('idx_booking_events_booking_created', 'booking_events', ['booking_id', 'created_at'])
    op.create_index('idx_booking_events_type_created', 'booking_events', ['event_type', 'created_at'])
    op.create_index('idx_booking_events_actor', 'booking_events', ['actor_id', 'created_at'])

    # Create driver_steps table
    op.create_table(
        'driver_steps',
        sa.Column('step_id', postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column('booking_id', postgresql.UUID(as_uuid=True), nullable=False, comment='Reference to booking in booking-engagement service'),
        sa.Column('service_type', sa.String(50), nullable=False, comment='Service type: general_repair, quick_service, emergency, tow'),
        sa.Column('step_name', sa.String(100), nullable=False, comment='Step identifier: drive_to_location, check_car, etc.'),
        sa.Column('step_display_name', sa.String(150), nullable=False, comment='Human-readable step name'),
        sa.Column('step_order', sa.Integer(), nullable=False, comment='Order of step in workflow (1-based)'),
        sa.Column('status', sa.String(20), nullable=False, default='pending', comment='Step status: pending, in_progress, completed, skipped'),
        sa.Column('started_at', sa.DateTime(timezone=True), nullable=True, comment='When step was started'),
        sa.Column('completed_at', sa.DateTime(timezone=True), nullable=True, comment='When step was completed'),
        sa.Column('driver_id', postgresql.UUID(as_uuid=True), nullable=False, comment='Personnel ID of assigned driver/technician'),
        sa.Column('step_data', postgresql.JSONB(astext_type=sa.Text()), nullable=True, comment='Step-specific data: images, prices, notes, location'),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.text('now()'), comment='Record creation timestamp'),
        sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.text('now()'), comment='Last update timestamp'),
        sa.PrimaryKeyConstraint('step_id'),
        sa.UniqueConstraint('booking_id', 'step_order', name='uq_driver_steps_booking_order')
    )
    op.create_index('idx_driver_steps_step_id', 'driver_steps', ['step_id'])
    op.create_index('idx_driver_steps_booking_id', 'driver_steps', ['booking_id'])
    op.create_index('idx_driver_steps_driver_id', 'driver_steps', ['driver_id'])
    op.create_index('idx_driver_steps_booking_status', 'driver_steps', ['booking_id', 'status'])
    op.create_index('idx_driver_steps_driver', 'driver_steps', ['driver_id', 'created_at'])

    # Create approval_requests table
    op.create_table(
        'approval_requests',
        sa.Column('approval_id', postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column('booking_id', postgresql.UUID(as_uuid=True), nullable=False, comment='Reference to booking in booking-engagement service'),
        sa.Column('step_id', postgresql.UUID(as_uuid=True), nullable=True, comment='Reference to driver step that triggered this approval'),
        sa.Column('approval_type', sa.String(50), nullable=False, comment='Type: price_declaration, additional_price, inspection_images'),
        sa.Column('status', sa.String(20), nullable=False, default='pending', comment='Status: pending, approved, rejected, expired'),
        sa.Column('requested_by', postgresql.UUID(as_uuid=True), nullable=False, comment='Driver/technician who requested approval'),
        sa.Column('requested_data', postgresql.JSONB(astext_type=sa.Text()), nullable=False, comment='Approval request data: {original_price, new_price, reason, images}'),
        sa.Column('responded_by', postgresql.UUID(as_uuid=True), nullable=True, comment='Customer/admin who responded'),
        sa.Column('response_data', postgresql.JSONB(astext_type=sa.Text()), nullable=True, comment='Response data: {approved, reason, selected_option}'),
        sa.Column('is_blocking', sa.Boolean(), nullable=False, default=True, comment='Whether this approval blocks driver progress'),
        sa.Column('timeout_minutes', sa.Integer(), nullable=False, default=30, comment='Minutes until approval expires'),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.text('now()'), comment='Request creation timestamp'),
        sa.Column('responded_at', sa.DateTime(timezone=True), nullable=True, comment='When response was received'),
        sa.Column('expires_at', sa.DateTime(timezone=True), nullable=False, comment='When the approval request expires'),
        sa.PrimaryKeyConstraint('approval_id'),
        sa.ForeignKeyConstraint(['step_id'], ['driver_steps.step_id'], name='fk_approval_requests_step_id', ondelete='SET NULL')
    )
    op.create_index('idx_approval_requests_approval_id', 'approval_requests', ['approval_id'])
    op.create_index('idx_approval_requests_booking_id', 'approval_requests', ['booking_id'])
    op.create_index('idx_approval_requests_step_id', 'approval_requests', ['step_id'])
    op.create_index('idx_approval_requests_status', 'approval_requests', ['status'])
    op.create_index('idx_approval_requests_requested_by', 'approval_requests', ['requested_by'])
    op.create_index('idx_approval_requests_booking_status', 'approval_requests', ['booking_id', 'status'])
    op.create_index('idx_approval_requests_pending', 'approval_requests', ['status', 'expires_at'])
    op.create_index('idx_approval_requests_requester', 'approval_requests', ['requested_by', 'created_at'])


def downgrade() -> None:
    op.drop_table('approval_requests')
    op.drop_table('driver_steps')
    op.drop_table('booking_events')
