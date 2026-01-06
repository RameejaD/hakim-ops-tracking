"""
Event store model for real-time event tracking and audit trail.
"""

from datetime import datetime, timezone
from sqlalchemy import String, DateTime, Index, Boolean
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import Mapped, mapped_column
import uuid

from app.core.database import Base


class BookingEvent(Base):
    """
    Full audit trail for all booking-related events.
    Events are published to SNS/SQS and stored here for persistence.
    """

    __tablename__ = "booking_events"

    event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, index=True
    )
    booking_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="Reference to booking in booking-engagement service",
    )
    event_type: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
        index=True,
        comment="Event type: booking.created, driver.step_updated, etc.",
    )
    event_data: Mapped[dict] = mapped_column(
        JSONB,
        nullable=False,
        comment="Event payload as JSON",
    )
    actor_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="User who triggered the event",
    )
    actor_role: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        comment="Role of actor: customer, driver, technician, admin",
    )
    synced_from_offline: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        comment="Whether this event was synced from offline queue",
    )
    original_timestamp: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="Original timestamp if synced from offline (for ordering)",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        comment="Event creation timestamp",
    )

    __table_args__ = (
        Index("idx_booking_events_booking_created", "booking_id", "created_at"),
        Index("idx_booking_events_type_created", "event_type", "created_at"),
        Index("idx_booking_events_actor", "actor_id", "created_at"),
    )

    def __repr__(self) -> str:
        return f"<BookingEvent(event_id={self.event_id}, booking_id={self.booking_id}, type={self.event_type})>"
