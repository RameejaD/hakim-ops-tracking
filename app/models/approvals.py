"""
Approval request model for blocking workflow approvals.
"""

from datetime import datetime, timedelta, timezone
from sqlalchemy import String, DateTime, Index, Boolean, Integer
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import Mapped, mapped_column
import uuid
from enum import Enum

from app.core.database import Base


class ApprovalType(str, Enum):
    """Types of approvals that can be requested."""

    PRICE_DECLARATION = "price_declaration"  # General repair price declaration
    ADDITIONAL_PRICE = "additional_price"  # Quick/Emergency service additional price
    INSPECTION_IMAGES = "inspection_images"  # Car inspection images approval


class ApprovalStatus(str, Enum):
    """Status of an approval request."""

    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    EXPIRED = "expired"


class ApprovalRequest(Base):
    """
    Approval requests for blocking workflows.
    Used when driver needs customer approval to proceed (e.g., price changes).
    """

    __tablename__ = "approval_requests"

    approval_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4, index=True
    )
    booking_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="Reference to booking in booking-engagement service",
    )
    step_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        nullable=True,
        index=True,
        comment="Reference to driver step that triggered this approval",
    )
    approval_type: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        comment="Type: price_declaration, additional_price, inspection_images",
    )
    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default=ApprovalStatus.PENDING.value,
        index=True,
        comment="Status: pending, approved, rejected, expired",
    )
    requested_by: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="Driver/technician who requested approval",
    )
    requested_data: Mapped[dict] = mapped_column(
        JSONB,
        nullable=False,
        comment="Approval request data: {original_price, new_price, reason, images}",
    )
    responded_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        nullable=True,
        comment="Customer/admin who responded",
    )
    response_data: Mapped[dict | None] = mapped_column(
        JSONB,
        nullable=True,
        comment="Response data: {approved, reason, selected_option}",
    )
    is_blocking: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        comment="Whether this approval blocks driver progress",
    )
    timeout_minutes: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=30,
        comment="Minutes until approval expires",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        comment="Request creation timestamp",
    )
    responded_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="When response was received",
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        comment="When the approval request expires",
    )

    __table_args__ = (
        Index("idx_approval_requests_booking_status", "booking_id", "status"),
        Index("idx_approval_requests_pending", "status", "expires_at"),
        Index("idx_approval_requests_requester", "requested_by", "created_at"),
    )

    def __init__(self, **kwargs):
        # Set default expires_at based on timeout_minutes if not provided
        if "expires_at" not in kwargs and "timeout_minutes" in kwargs:
            kwargs["expires_at"] = datetime.now(timezone.utc) + timedelta(
                minutes=kwargs["timeout_minutes"]
            )
        elif "expires_at" not in kwargs:
            kwargs["expires_at"] = datetime.now(timezone.utc) + timedelta(minutes=30)
        super().__init__(**kwargs)

    @property
    def is_expired(self) -> bool:
        """Check if the approval request has expired."""
        return (
            datetime.now(timezone.utc) > self.expires_at if self.expires_at else False
        )

    def __repr__(self) -> str:
        return f"<ApprovalRequest(approval_id={self.approval_id}, booking_id={self.booking_id}, type={self.approval_type}, status={self.status})>"
