"""
Driver step tracking model for service workflow management.
"""

from datetime import datetime
from sqlalchemy import String, DateTime, Index, Integer, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import Mapped, mapped_column
import uuid
from enum import Enum

from app.core.database import Base


class ServiceType(str, Enum):
    """Service types with different step workflows."""

    GENERAL_REPAIR = "general_repair"
    QUICK_SERVICE = "quick_service"
    EMERGENCY = "emergency"
    TOW = "tow"


class StepStatus(str, Enum):
    """Status of a driver step."""

    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    SKIPPED = "skipped"


# Step definitions per service type
SERVICE_TYPE_STEPS = {
    ServiceType.GENERAL_REPAIR: [
        {"order": 1, "name": "drive_to_location", "display_name": "Drive to location"},
        {"order": 2, "name": "check_car", "display_name": "Check car"},
        {
            "order": 3,
            "name": "price_declaration",
            "display_name": "Price Declaration",
            "requires_approval": True,
        },
        {"order": 4, "name": "fix_car", "display_name": "Fix Car"},
        {
            "order": 5,
            "name": "payment_collection",
            "display_name": "Payment Collection",
        },
        {
            "order": 6,
            "name": "car_delivered_confirmation",
            "display_name": "Car Delivered Confirmation",
        },
    ],
    ServiceType.QUICK_SERVICE: [
        {"order": 1, "name": "drive_to_location", "display_name": "Drive to location"},
        {"order": 2, "name": "check_car", "display_name": "Check car"},
        {"order": 3, "name": "check_inventory", "display_name": "Check Inventory"},
        {"order": 4, "name": "fix_car", "display_name": "Fix Car"},
        {
            "order": 5,
            "name": "additional_price",
            "display_name": "Additional Price",
            "requires_approval": True,
        },
        {
            "order": 6,
            "name": "payment_collection",
            "display_name": "Payment Collection",
        },
        {
            "order": 7,
            "name": "car_delivered_confirmation",
            "display_name": "Car Delivered Confirmation",
        },
    ],
    ServiceType.EMERGENCY: [
        {"order": 1, "name": "drive_to_location", "display_name": "Drive to location"},
        {"order": 2, "name": "check_car", "display_name": "Check car"},
        {"order": 3, "name": "check_inventory", "display_name": "Check Inventory"},
        {"order": 4, "name": "fix_car", "display_name": "Fix Car"},
        {
            "order": 5,
            "name": "additional_price",
            "display_name": "Additional Price",
            "requires_approval": True,
        },
        {
            "order": 6,
            "name": "payment_collection",
            "display_name": "Payment Collection",
        },
        {
            "order": 7,
            "name": "car_delivered_confirmation",
            "display_name": "Car Delivered Confirmation",
        },
    ],
    ServiceType.TOW: [
        {"order": 1, "name": "drive_to_location", "display_name": "Drive to location"},
        {"order": 2, "name": "car_checked", "display_name": "Car Checked"},
        {"order": 3, "name": "towing_done", "display_name": "Towing done"},
        {"order": 4, "name": "drop_off_car", "display_name": "Drop-off car"},
        {
            "order": 5,
            "name": "car_delivered_confirmation",
            "display_name": "Car Delivered Confirmation",
        },
    ],
}


class DriverStep(Base):
    """
    Driver step tracking per booking.
    Tracks progress through service workflow steps.
    """

    __tablename__ = "driver_steps"

    step_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, index=True
    )
    booking_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="Reference to booking in booking-engagement service",
    )
    service_type: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        comment="Service type: general_repair, quick_service, emergency, tow",
    )
    step_name: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
        comment="Step identifier: drive_to_location, check_car, etc.",
    )
    step_display_name: Mapped[str] = mapped_column(
        String(150),
        nullable=False,
        comment="Human-readable step name",
    )
    step_order: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        comment="Order of step in workflow (1-based)",
    )
    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default=StepStatus.PENDING.value,
        comment="Step status: pending, in_progress, completed, skipped",
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="When step was started",
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="When step was completed",
    )
    driver_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="Personnel ID of assigned driver/technician",
    )
    step_data: Mapped[dict | None] = mapped_column(
        JSONB,
        nullable=True,
        comment="Step-specific data: images, prices, notes, location",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=datetime.utcnow,
        comment="Record creation timestamp",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
        comment="Last update timestamp",
    )

    __table_args__ = (
        UniqueConstraint(
            "booking_id", "step_order", name="uq_driver_steps_booking_order"
        ),
        Index("idx_driver_steps_booking_status", "booking_id", "status"),
        Index("idx_driver_steps_driver", "driver_id", "created_at"),
    )

    def __repr__(self) -> str:
        return f"<DriverStep(step_id={self.step_id}, booking_id={self.booking_id}, step={self.step_name}, status={self.status})>"
