"""
Pydantic schemas for all real-time event types.
"""

from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Optional, List
from uuid import UUID
from pydantic import BaseModel, Field


class EventType(str, Enum):
    """All supported event types."""

    # Booking events
    BOOKING_CREATED = "booking.created"
    BOOKING_STATUS_CHANGED = "booking.status_changed"
    BOOKING_CANCELLED = "booking.cancelled"
    BOOKING_TECHNICIAN_ASSIGNED = "booking.technician_assigned"

    # Dispatch events (driver assignment workflow)
    DISPATCH_CREATED = "dispatch.created"
    DISPATCH_ACCEPTED = "dispatch.accepted"
    DISPATCH_REJECTED = "dispatch.rejected"
    DISPATCH_CANCELLED = "dispatch.cancelled"
    SERVICE_STARTED = "service.started"
    SERVICE_COMPLETED = "service.completed"

    # Driver step events
    DRIVER_STEP_UPDATED = "driver.step_updated"
    DRIVER_LOCATION_UPDATED = "driver.location_updated"

    # Quotation events
    QUOTATION_SENT = "quotation.sent"
    QUOTATION_APPROVED = "quotation.approved"
    QUOTATION_REVISION_REQUESTED = "quotation.revision_requested"

    # Approval events
    APPROVAL_PRICE_REQUESTED = "approval.price_requested"
    APPROVAL_PRICE_RESPONSE = "approval.price_response"

    # Payment events
    PAYMENT_CONFIRMED = "payment.confirmed"
    PAYMENT_FAILED = "payment.failed"


class ActorRole(str, Enum):
    """Roles of actors who can trigger events."""

    CUSTOMER = "customer"
    DRIVER = "driver"
    TECHNICIAN = "technician"
    TOW_DRIVER = "tow_driver"
    ADMIN = "admin"
    SYSTEM = "system"


class EventMetadata(BaseModel):
    """Metadata attached to every event."""

    event_id: UUID = Field(..., description="Unique event identifier")
    event_type: EventType = Field(..., description="Type of the event")
    timestamp: datetime = Field(
        default_factory=datetime.utcnow, description="When the event occurred"
    )
    actor_id: UUID = Field(..., description="User who triggered the event")
    actor_role: ActorRole = Field(..., description="Role of the actor")
    booking_id: UUID = Field(..., description="Related booking ID")
    synced_from_offline: bool = Field(
        default=False, description="Whether synced from offline"
    )
    original_timestamp: Optional[datetime] = Field(
        None, description="Original timestamp if offline sync"
    )

    class Config:
        use_enum_values = True


class BaseEvent(BaseModel):
    """Base class for all events."""

    metadata: EventMetadata = Field(..., description="Event metadata")

    class Config:
        use_enum_values = True


# =============================================================================
# Booking Events
# =============================================================================


class LocationCoordinates(BaseModel):
    """Geographic coordinates."""

    latitude: float = Field(..., ge=-90, le=90)
    longitude: float = Field(..., ge=-180, le=180)


class BookingCreatedData(BaseModel):
    """Data payload for booking.created event."""

    reference_id: str = Field(..., description="Human-readable booking reference")
    user_id: UUID = Field(..., description="Customer who created the booking")
    service_id: UUID = Field(..., description="Service catalog ID")
    service_name: str = Field(..., description="Name of the service")
    booking_type: str = Field(..., description="scheduled or express")
    pickup_address: str = Field(..., description="Pickup location address")
    pickup_location: Optional[LocationCoordinates] = None
    scheduled_at: Optional[datetime] = Field(
        None, description="Scheduled time if applicable"
    )
    price_mode: str = Field(..., description="show_price or contact_call_centre")
    total_amount: Optional[Decimal] = Field(
        None, description="Total amount if show_price"
    )


class BookingCreatedEvent(BaseEvent):
    """Event emitted when a new booking is created."""

    data: BookingCreatedData = Field(..., description="Booking creation data")


class BookingStatusChangedData(BaseModel):
    """Data payload for booking.status_changed event."""

    reference_id: str = Field(..., description="Booking reference")
    previous_status: str = Field(..., description="Previous booking status")
    new_status: str = Field(..., description="New booking status")
    reason: Optional[str] = Field(None, description="Reason for status change")
    changed_by_role: str = Field(..., description="Role of user who changed status")


class BookingStatusChangedEvent(BaseEvent):
    """Event emitted when booking status changes."""

    data: BookingStatusChangedData = Field(..., description="Status change data")


class BookingCancelledData(BaseModel):
    """Data payload for booking.cancelled event."""

    reference_id: str = Field(..., description="Booking reference")
    cancelled_by: UUID = Field(..., description="User who cancelled")
    cancelled_by_role: str = Field(..., description="Role of user who cancelled")
    reason: Optional[str] = Field(None, description="Cancellation reason")
    refund_amount: Optional[Decimal] = Field(
        None, description="Refund amount if applicable"
    )


class BookingCancelledEvent(BaseEvent):
    """Event emitted when a booking is cancelled."""

    data: BookingCancelledData = Field(..., description="Cancellation data")


class TechnicianInfo(BaseModel):
    """Basic technician/driver information."""

    personnel_id: UUID = Field(..., description="Personnel ID")
    full_name: str = Field(..., description="Full name")
    phone: Optional[str] = Field(None, description="Phone number")
    role: str = Field(..., description="driver, technician, tow_driver")
    profile_picture_url: Optional[str] = Field(None, description="Profile picture URL")


class BookingTechnicianAssignedData(BaseModel):
    """Data payload for booking.technician_assigned event."""

    reference_id: str = Field(..., description="Booking reference")
    technician: TechnicianInfo = Field(..., description="Assigned technician info")
    previous_technician_id: Optional[UUID] = Field(
        None, description="Previous technician if reassignment"
    )
    assigned_by: UUID = Field(..., description="Admin who assigned")
    service_type: str = Field(..., description="Service type for step workflow")


class BookingTechnicianAssignedEvent(BaseEvent):
    """Event emitted when a technician is assigned to a booking."""

    data: BookingTechnicianAssignedData = Field(..., description="Assignment data")


# =============================================================================
# Driver Step Events
# =============================================================================


class DriverStepUpdatedData(BaseModel):
    """Data payload for driver.step_updated event."""

    step_id: UUID = Field(..., description="Step ID")
    step_name: str = Field(..., description="Step identifier")
    step_display_name: str = Field(..., description="Human-readable step name")
    step_order: int = Field(..., description="Step order in workflow")
    previous_status: str = Field(..., description="Previous step status")
    new_status: str = Field(
        ..., description="New step status: in_progress, completed, skipped"
    )
    service_type: str = Field(..., description="Service type")
    driver_id: UUID = Field(..., description="Driver/technician ID")
    step_metadata: Optional[dict] = Field(
        None, description="Step-specific data (images, notes)"
    )
    next_step: Optional[str] = Field(None, description="Next step name if available")
    requires_approval: bool = Field(
        default=False, description="Whether step requires customer approval"
    )


class DriverStepUpdatedEvent(BaseEvent):
    """Event emitted when a driver updates their workflow step."""

    data: DriverStepUpdatedData = Field(..., description="Step update data")


class DriverLocationUpdatedData(BaseModel):
    """Data payload for driver.location_updated event."""

    driver_id: UUID = Field(..., description="Driver/technician ID")
    location: LocationCoordinates = Field(..., description="Current location")
    heading: Optional[float] = Field(
        None, ge=0, le=360, description="Heading in degrees"
    )
    speed: Optional[float] = Field(None, ge=0, description="Speed in km/h")
    accuracy: Optional[float] = Field(
        None, ge=0, description="Location accuracy in meters"
    )
    current_step: Optional[str] = Field(None, description="Current workflow step")
    eta_minutes: Optional[int] = Field(
        None, description="ETA to destination in minutes"
    )


class DriverLocationUpdatedEvent(BaseEvent):
    """Event emitted for driver location updates."""

    data: DriverLocationUpdatedData = Field(..., description="Location data")


# =============================================================================
# Quotation Events
# =============================================================================


class QuotationServiceItem(BaseModel):
    """Service item in a quotation."""

    service_id: UUID = Field(..., description="Service catalog ID")
    service_name: str = Field(..., description="Service name")
    quantity: int = Field(..., ge=1)
    price: Decimal = Field(..., ge=0)
    discount_amount: Decimal = Field(default=Decimal("0.00"), ge=0)


class QuotationPartItem(BaseModel):
    """Part item in a quotation."""

    part_description: str = Field(..., description="Part description")
    quantity: int = Field(..., ge=1)
    price: Decimal = Field(..., ge=0)
    discount: Decimal = Field(default=Decimal("0.00"), ge=0)


class QuotationSentData(BaseModel):
    """Data payload for quotation.sent event."""

    quotation_id: UUID = Field(..., description="Quotation ID")
    reference_id: str = Field(..., description="Booking reference")
    services: List[QuotationServiceItem] = Field(
        default=[], description="Service items"
    )
    parts: List[QuotationPartItem] = Field(default=[], description="Part items")
    total_amount: Decimal = Field(..., description="Total quotation amount")
    valid_until: Optional[str] = Field(None, description="Validity date YYYY-MM-DD")
    notes: Optional[str] = Field(None, description="Quotation notes for customer")


class QuotationSentEvent(BaseEvent):
    """Event emitted when a quotation is sent to customer."""

    data: QuotationSentData = Field(..., description="Quotation data")


class QuotationApprovedData(BaseModel):
    """Data payload for quotation.approved event."""

    quotation_id: UUID = Field(..., description="Quotation ID")
    reference_id: str = Field(..., description="Booking reference")
    approved_amount: Decimal = Field(..., description="Approved amount")
    approved_by: UUID = Field(..., description="Customer who approved")


class QuotationApprovedEvent(BaseEvent):
    """Event emitted when customer approves a quotation."""

    data: QuotationApprovedData = Field(..., description="Approval data")


class QuotationRevisionRequestedData(BaseModel):
    """Data payload for quotation.revision_requested event."""

    quotation_id: UUID = Field(..., description="Quotation ID")
    reference_id: str = Field(..., description="Booking reference")
    requested_by: UUID = Field(..., description="Customer who requested revision")
    reason: Optional[str] = Field(None, description="Reason for revision request")
    suggested_changes: Optional[str] = Field(None, description="Customer's suggestions")


class QuotationRevisionRequestedEvent(BaseEvent):
    """Event emitted when customer requests quotation revision."""

    data: QuotationRevisionRequestedData = Field(
        ..., description="Revision request data"
    )


# =============================================================================
# Approval Events
# =============================================================================


class ApprovalPriceRequestedData(BaseModel):
    """Data payload for approval.price_requested event (blocking)."""

    approval_id: UUID = Field(..., description="Approval request ID")
    step_id: Optional[UUID] = Field(None, description="Related driver step ID")
    approval_type: str = Field(..., description="price_declaration or additional_price")
    original_price: Optional[Decimal] = Field(None, description="Original quoted price")
    new_price: Decimal = Field(..., description="New price requiring approval")
    price_difference: Optional[Decimal] = Field(None, description="Difference amount")
    reason: str = Field(..., description="Reason for price change")
    images: List[str] = Field(default=[], description="Supporting image URLs")
    requested_by: UUID = Field(..., description="Driver who requested")
    timeout_minutes: int = Field(default=30, description="Minutes until expiry")
    expires_at: datetime = Field(..., description="Expiration timestamp")


class ApprovalPriceRequestedEvent(BaseEvent):
    """Event emitted when driver requests price approval (blocking)."""

    data: ApprovalPriceRequestedData = Field(..., description="Price approval request")


class ApprovalPriceResponseData(BaseModel):
    """Data payload for approval.price_response event."""

    approval_id: UUID = Field(..., description="Approval request ID")
    step_id: Optional[UUID] = Field(None, description="Related driver step ID")
    approved: bool = Field(..., description="Whether price was approved")
    responded_by: UUID = Field(..., description="Customer/admin who responded")
    response_reason: Optional[str] = Field(None, description="Reason if rejected")
    final_price: Decimal = Field(..., description="Final agreed price")


class ApprovalPriceResponseEvent(BaseEvent):
    """Event emitted when customer responds to price approval request."""

    data: ApprovalPriceResponseData = Field(..., description="Price approval response")


# =============================================================================
# Payment Events
# =============================================================================


class PaymentConfirmedData(BaseModel):
    """Data payload for payment.confirmed event."""

    payment_id: UUID = Field(..., description="Payment transaction ID")
    reference_id: str = Field(..., description="Booking reference")
    amount: Decimal = Field(..., description="Payment amount")
    payment_method: str = Field(..., description="cash, card, fib")
    transaction_reference: Optional[str] = Field(
        None, description="External transaction ref"
    )
    paid_at: datetime = Field(..., description="Payment timestamp")


class PaymentConfirmedEvent(BaseEvent):
    """Event emitted when payment is confirmed."""

    data: PaymentConfirmedData = Field(..., description="Payment confirmation data")


class PaymentFailedData(BaseModel):
    """Data payload for payment.failed event."""

    payment_id: Optional[UUID] = Field(
        None, description="Payment transaction ID if available"
    )
    reference_id: str = Field(..., description="Booking reference")
    amount: Decimal = Field(..., description="Attempted payment amount")
    payment_method: str = Field(..., description="cash, card, fib")
    failure_reason: str = Field(..., description="Reason for failure")
    error_code: Optional[str] = Field(
        None, description="Error code from payment provider"
    )


class PaymentFailedEvent(BaseEvent):
    """Event emitted when payment fails."""

    data: PaymentFailedData = Field(..., description="Payment failure data")


# =============================================================================
# Event Factory
# =============================================================================

EVENT_TYPE_TO_SCHEMA = {
    EventType.BOOKING_CREATED: BookingCreatedEvent,
    EventType.BOOKING_STATUS_CHANGED: BookingStatusChangedEvent,
    EventType.BOOKING_CANCELLED: BookingCancelledEvent,
    EventType.BOOKING_TECHNICIAN_ASSIGNED: BookingTechnicianAssignedEvent,
    EventType.DRIVER_STEP_UPDATED: DriverStepUpdatedEvent,
    EventType.DRIVER_LOCATION_UPDATED: DriverLocationUpdatedEvent,
    EventType.QUOTATION_SENT: QuotationSentEvent,
    EventType.QUOTATION_APPROVED: QuotationApprovedEvent,
    EventType.QUOTATION_REVISION_REQUESTED: QuotationRevisionRequestedEvent,
    EventType.APPROVAL_PRICE_REQUESTED: ApprovalPriceRequestedEvent,
    EventType.APPROVAL_PRICE_RESPONSE: ApprovalPriceResponseEvent,
    EventType.PAYMENT_CONFIRMED: PaymentConfirmedEvent,
    EventType.PAYMENT_FAILED: PaymentFailedEvent,
}


def parse_event(event_type: str, event_data: dict) -> BaseEvent:
    """
    Parse raw event data into the appropriate event schema.

    Args:
        event_type: The event type string
        event_data: Raw event data dictionary

    Returns:
        Parsed event object

    Raises:
        ValueError: If event type is unknown
    """
    try:
        event_type_enum = EventType(event_type)
    except ValueError:
        raise ValueError(f"Unknown event type: {event_type}")

    schema_class = EVENT_TYPE_TO_SCHEMA.get(event_type_enum)
    if not schema_class:
        raise ValueError(f"No schema defined for event type: {event_type}")

    return schema_class(**event_data)
