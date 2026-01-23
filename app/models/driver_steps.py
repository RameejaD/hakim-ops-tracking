"""
Driver step tracking model for service workflow management.
"""

from datetime import datetime, timezone
from sqlalchemy import String, DateTime, Index, Integer, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import Mapped, mapped_column
import uuid
from enum import Enum
from typing import Optional

from app.core.database import Base


class ServiceType(str, Enum):
    """
    Service types based on routing_option (fulfillment type).
    Price mode affects quotation/payment steps within these workflows.
    """

    # Legacy service types (kept for backward compatibility)
    GENERAL_REPAIR = "general_repair"
    QUICK_SERVICE = "quick_service"
    EMERGENCY = "emergency"
    TOW = "tow"

    # New service types based on routing_option (fulfillment type)
    HAKIM_VAN = "hakim_van"  # Mobile service van
    HAKIM_VALET = "hakim_valet"  # Pickup, service at center, return
    SERVICE_CENTER = "service_center"  # Customer drives to center
    TOWING = "tow_partner"  # Towing service


class StepStatus(str, Enum):
    """Status of a driver step."""

    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    SKIPPED = "skipped"


# Step definitions per service type
# NOTE: For quotation-based services, quotation steps are inserted dynamically
# based on price_mode at step initialization time

SERVICE_TYPE_STEPS = {
    # =========================================================================
    # Legacy service types (backward compatibility)
    # =========================================================================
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
        {"order": 3, "name": "fix_car", "display_name": "Fix Car"},
        {
            "order": 4,
            "name": "payment_collection",
            "display_name": "Payment Collection",
        },
        {
            "order": 5,
            "name": "car_delivered_confirmation",
            "display_name": "Car Delivered Confirmation",
        },
    ],
    ServiceType.EMERGENCY: [
        {"order": 1, "name": "drive_to_location", "display_name": "Drive to location"},
        {"order": 2, "name": "check_car", "display_name": "Check car"},
        {"order": 3, "name": "fix_car", "display_name": "Fix Car"},
        {
            "order": 4,
            "name": "payment_collection",
            "display_name": "Payment Collection",
        },
        {
            "order": 5,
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
    # =========================================================================
    # New service types based on routing_option
    # =========================================================================
    ServiceType.HAKIM_VAN: [
        # Quotation steps inserted here if price_mode = "contact_call_centre"
        {"order": 1, "name": "drive_to_location", "display_name": "Drive to Location"},
        {
            "order": 2,
            "name": "check_car",
            "display_name": "Check Car",
            "requires_approval": True,
        },
        {"order": 3, "name": "fix_car", "display_name": "Fix Car"},
        {
            "order": 4,
            "name": "payment_collection",
            "display_name": "Payment Collection",
        },
        {
            "order": 5,
            "name": "car_delivered_confirmation",
            "display_name": "Car Delivery",
        },
    ],
    ServiceType.HAKIM_VALET: [
        # Quotation steps inserted here if price_mode = "contact_call_centre"
        # Driver Phase 1: Pickup & Deliver to SC
        {
            "order": 1,
            "name": "drive_to_location",
            "display_name": "Drive to Location",
            "actor": "driver",
        },
        {
            "order": 2,
            "name": "check_car",
            "display_name": "Check Car",
            "requires_approval": True,
            "actor": "driver",
        },
        {
            "order": 3,
            "name": "deliver_to_service_center",
            "display_name": "Deliver to Service Center",
            "actor": "driver",
        },
        # SC Phase: Service at SC
        {
            "order": 4,
            "name": "inspect_car",
            "display_name": "Inspect Car",
            "actor": "service_center",
        },
        # Additional quotation step may be inserted here for additional work
        {
            "order": 5,
            "name": "fix_car",
            "display_name": "Fix Car",
            "actor": "service_center",
        },
        # Driver Phase 2: Return to Customer
        {
            "order": 6,
            "name": "return_vehicle",
            "display_name": "Return Vehicle",
            "actor": "driver",
        },
        {
            "order": 7,
            "name": "payment_collection",
            "display_name": "Payment Collection",
            "actor": "driver",
        },
        {
            "order": 8,
            "name": "car_delivered_confirmation",
            "display_name": "Car Delivery",
            "actor": "driver",
        },
    ],
    ServiceType.TOWING: [
        # Driver workflow only (quotation handled separately by admin)
        {"order": 1, "name": "drive_to_location", "display_name": "Drive to Location"},
        {
            "order": 2,
            "name": "check_car",
            "display_name": "Check Car",
            "requires_approval": True,
        },
        {"order": 3, "name": "towing", "display_name": "Tow Car"},
        {
            "order": 4,
            "name": "payment_collection",
            "display_name": "Collect Payment",
        },
        {
            "order": 5,
            "name": "car_delivered_confirmation",
            "display_name": "Car Delivery Confirmation",
        },
    ],
    ServiceType.SERVICE_CENTER: [
        # Customer-driven workflow (no driver assignment)
        # Quotation steps inserted here if price_mode = "contact_call_centre"
        {
            "order": 1,
            "name": "customer_drive_to_center",
            "display_name": "Customer Driving",
        },
        {"order": 2, "name": "check_car", "display_name": "Check Car"},
        {"order": 3, "name": "inspect_car", "display_name": "Inspect Car"},
        # Additional quotation step may be inserted here if additional work found
        {"order": 4, "name": "fix_car", "display_name": "Fix Car"},
        {
            "order": 5,
            "name": "payment_collection",
            "display_name": "Payment Collection",
        },
        {
            "order": 6,
            "name": "car_ready_for_pickup",
            "display_name": "Car Ready for Pickup",
        },
    ],
}


# Quotation step definitions that can be inserted dynamically
QUOTATION_STEPS = [
    {"name": "pending_quotation", "display_name": "Pending Quotation"},
    {
        "name": "quotation_sent",
        "display_name": "Quotation Sent",
        "requires_approval": True,
    },
    {"name": "quotation_approved", "display_name": "Quotation Approved"},
]


def get_steps_for_service(
    service_type: ServiceType,
    price_mode: str = "show_price",
    payment_method: Optional[str] = None,
) -> list[dict]:
    """
    Get the complete step list for a service, dynamically inserting quotation steps
    and filtering payment collection based on payment method.

    Args:
        service_type: The service type (routing_option based)
        price_mode: "show_price" (fixed) or "contact_call_centre" (quotation required)
        payment_method: Payment method (cod, online, etc). If not cod, payment_collection is excluded

    Returns:
        List of step definitions with correct ordering
    """
    base_steps = SERVICE_TYPE_STEPS.get(service_type, []).copy()

    # Filter out payment_collection step if payment is not COD
    # COD = Cash on Delivery (payment collected by technician)
    # Other methods (FastPay, FIB, Zain Cash, Card) = Already paid online
    if payment_method and payment_method.lower() != "cod":
        base_steps = [
            step for step in base_steps if step["name"] != "payment_collection"
        ]

    # Towing uses driver-focused steps (quotation handled separately)
    # No quotation steps added dynamically for towing
    if service_type == ServiceType.TOWING:
        return base_steps

    # For other service types, insert quotation steps if needed
    if price_mode in ("contact_call_centre", "contact call center"):
        # Insert quotation steps at the beginning (before driver/customer actions)
        quotation_steps_with_order = []
        for idx, step in enumerate(QUOTATION_STEPS, start=1):
            quotation_steps_with_order.append({**step, "order": idx})

        # Renumber base steps to come after quotation steps
        offset = len(QUOTATION_STEPS)
        renumbered_base_steps = []
        for step in base_steps:
            renumbered_base_steps.append({**step, "order": int(step["order"]) + offset})

        return quotation_steps_with_order + renumbered_base_steps

    # Fixed price - return base steps as-is
    return base_steps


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
    actor: Mapped[str | None] = mapped_column(
        String(50),
        nullable=True,
        comment="Who performs this step: driver, service_center, customer, etc.",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        comment="Record creation timestamp",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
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
