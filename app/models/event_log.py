"""
Event Log model for persistent event storage.
"""

from datetime import datetime, timezone
from sqlalchemy import String, DateTime, Index
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import Mapped, mapped_column
import uuid

from app.core.database import Base


class EventLog(Base):
    """
    Model for persistent event storage.

    Stores all booking/dispatch events for:
    - Offline sync when clients reconnect
    - Audit trail and compliance
    - Event replay and debugging
    - Analytics and reporting
    """

    __tablename__ = "event_log"

    event_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        index=True,
        comment="Unique event ID",
    )
    event_type: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
        index=True,
        comment="Event type (e.g., dispatch.accepted, booking.created)",
    )

    # Event metadata
    booking_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        nullable=True,
        index=True,
        comment="Related booking ID",
    )
    dispatch_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        nullable=True,
        index=True,
        comment="Related dispatch ID",
    )
    actor_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        nullable=True,
        index=True,
        comment="User/entity that triggered the event",
    )
    actor_role: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
        comment="Role of the actor (driver, customer, admin, system)",
    )

    # Event payload
    event_data: Mapped[dict] = mapped_column(
        JSONB, nullable=False, comment="Event payload data"
    )

    # Target audiences and delivery tracking
    target_rooms: Mapped[list] = mapped_column(
        JSONB,
        nullable=False,
        default=list,
        comment='WebSocket rooms this event targets (e.g., ["driver:uuid", "customer:uuid", "admin:dashboard"])',
    )
    delivered_to_websocket: Mapped[list] = mapped_column(
        JSONB,
        nullable=False,
        default=list,
        comment="Rooms that received event via WebSocket",
    )
    delivered_to_sqs: Mapped[list] = mapped_column(
        JSONB,
        nullable=False,
        default=list,
        comment="Users/rooms that received event via SQS",
    )

    # Deduplication
    deduplication_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        index=True,
        comment="SHA256 hash for deduplication",
    )

    # Timestamps
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        index=True,
        comment="When event was created",
    )
    expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="When event expires (for auto-cleanup)",
    )

    # Service source
    service_source: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
        default="booking-engagement",
        comment="Which service created this event",
    )

    __table_args__ = (
        Index("idx_event_log_booking_created", "booking_id", "created_at"),
        Index("idx_event_log_type_created", "event_type", "created_at"),
        Index("idx_event_log_actor_created", "actor_id", "created_at"),
        Index("idx_event_log_dispatch", "dispatch_id", "created_at"),
        # Unique index for deduplication (only when deduplication_id is not NULL)
        Index(
            "idx_event_log_dedup",
            "deduplication_id",
            unique=True,
            postgresql_where="deduplication_id IS NOT NULL",
        ),
    )

    def __repr__(self) -> str:
        return f"<EventLog(event_id={self.event_id}, event_type={self.event_type}, booking_id={self.booking_id})>"
