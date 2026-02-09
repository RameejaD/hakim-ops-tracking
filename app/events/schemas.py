"""
Pydantic schemas for all real-time event types.
"""

from datetime import datetime, timezone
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
    APPROVAL_REQUESTED = "approval.requested"
    APPROVAL_RESPONSE = "approval.response"
    APPROVAL_EXPIRED = "approval.expired"

    # Payment events
    PAYMENT_INITIATED = "payment.initiated"
    PAYMENT_CONFIRMED = "payment.confirmed"
    PAYMENT_FAILED = "payment.failed"

    # Service lifecycle events
    SERVICE_IN_PROGRESS = "service.in_progress"

    # Driver arrival events
    DRIVER_ARRIVED = "driver.arrived"

    # Inspection events
    INSPECTION_STARTED = "inspection.started"
    INSPECTION_IMAGE_UPLOADED = "inspection.image_uploaded"

    # Rating events
    BOOKING_RATING_SUBMITTED = "booking.rating_submitted"

    # Exception events
    CUSTOMER_NOT_AVAILABLE = "customer.not_available"

    # Driver reconnection events
    DRIVER_RECONNECT_REQUIRED = "driver.reconnect_required"


class ActorRole(str, Enum):
    """Roles of actors who can trigger events."""

    CUSTOMER = "customer"
    DRIVER = "driver"
    TECHNICIAN = "technician"
    EMERGENCY_TECHNICIAN = "emergency_technician"
    TOW_DRIVER = "tow_driver"
    ADMIN = "admin"
    SYSTEM = "system"


class EventMetadata(BaseModel):
    """Metadata attached to every event."""

    event_id: UUID = Field(..., description="Unique event identifier")
    event_type: EventType = Field(..., description="Type of the event")
    timestamp: datetime = Field(
        default_factory=datetime.now(timezone.utc),
        description="When the event occurred",
    )
    actor_id: UUID = Field(..., description="User who triggered the event")
    actor_role: ActorRole = Field(..., description="Role of the actor")
    booking_id: UUID = Field(..., description="Related booking ID")
    dispatch_id: Optional[UUID] = Field(
        None, description="Related dispatch ID (if applicable)"
    )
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


class PaymentInitiatedData(BaseModel):
    """Data payload for payment.initiated event."""

    payment_id: UUID = Field(..., description="Payment transaction ID")
    order_id: str = Field(..., description="Unique order ID for payment gateway")
    reference_id: Optional[str] = Field(
        None, description="Booking reference if available"
    )
    amount: Decimal = Field(..., description="Payment amount")
    currency: str = Field(default="SAR", description="Payment currency")
    payment_method: str = Field(..., description="fastpay, card, cash")
    payment_url: Optional[str] = Field(
        None, description="Payment gateway URL for customer"
    )
    initiated_at: datetime = Field(..., description="Payment initiation timestamp")


class PaymentInitiatedEvent(BaseEvent):
    """Event emitted when payment is initiated."""

    data: PaymentInitiatedData = Field(..., description="Payment initiation data")


class PaymentConfirmedData(BaseModel):
    """Data payload for payment.confirmed event."""

    payment_id: UUID = Field(..., description="Payment transaction ID")
    order_id: str = Field(..., description="Order ID from payment gateway")
    reference_id: str = Field(..., description="Booking reference")
    amount: Decimal = Field(..., description="Payment amount")
    currency: str = Field(default="SAR", description="Payment currency")
    payment_method: str = Field(..., description="fastpay, card, cash, fib")
    transaction_reference: Optional[str] = Field(
        None, description="External transaction ref from gateway"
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
    order_id: Optional[str] = Field(None, description="Order ID if available")
    reference_id: Optional[str] = Field(None, description="Booking reference")
    amount: Decimal = Field(..., description="Attempted payment amount")
    currency: str = Field(default="SAR", description="Payment currency")
    payment_method: str = Field(..., description="fastpay, card, cash, fib")
    failure_reason: str = Field(..., description="Reason for failure")
    error_code: Optional[str] = Field(
        None, description="Error code from payment provider"
    )
    failed_at: datetime = Field(..., description="Failure timestamp")


class PaymentFailedEvent(BaseEvent):
    """Event emitted when payment fails."""

    data: PaymentFailedData = Field(..., description="Payment failure data")


# =============================================================================
# Service Lifecycle Events
# =============================================================================


class ServiceInProgressData(BaseModel):
    """Data payload for service.in_progress event."""

    reference_id: str = Field(..., description="Booking reference")
    driver_id: UUID = Field(..., description="Driver/technician ID")
    service_type: str = Field(..., description="Type of service being performed")
    started_at: datetime = Field(..., description="Service start timestamp")
    estimated_completion: Optional[datetime] = Field(
        None, description="Estimated completion time"
    )
    current_step: Optional[str] = Field(None, description="Current workflow step")


class ServiceInProgressEvent(BaseEvent):
    """Event emitted when service work begins."""

    data: ServiceInProgressData = Field(..., description="Service progress data")


# =============================================================================
# Driver Arrival Events
# =============================================================================


class DriverArrivedData(BaseModel):
    """Data payload for driver.arrived event."""

    reference_id: str = Field(..., description="Booking reference")
    driver_id: UUID = Field(..., description="Driver/technician ID")
    driver_name: str = Field(..., description="Driver name")
    location: LocationCoordinates = Field(..., description="Arrival location")
    arrived_at: datetime = Field(..., description="Arrival timestamp")
    travel_time_minutes: Optional[int] = Field(
        None, description="Actual travel time from assignment"
    )


class DriverArrivedEvent(BaseEvent):
    """Event emitted when driver arrives at customer location."""

    data: DriverArrivedData = Field(..., description="Driver arrival data")


# =============================================================================
# Inspection Events
# =============================================================================


class InspectionStartedData(BaseModel):
    """Data payload for inspection.started event."""

    inspection_id: UUID = Field(..., description="Inspection ID")
    reference_id: str = Field(..., description="Booking reference")
    driver_id: UUID = Field(..., description="Driver/technician ID")
    inspection_type: str = Field(..., description="Type of inspection")
    started_at: datetime = Field(..., description="Inspection start timestamp")


class InspectionStartedEvent(BaseEvent):
    """Event emitted when driver begins vehicle inspection."""

    data: InspectionStartedData = Field(..., description="Inspection start data")


class InspectionImageUploadedData(BaseModel):
    """Data payload for inspection.image_uploaded event."""

    inspection_id: UUID = Field(..., description="Inspection ID")
    reference_id: str = Field(..., description="Booking reference")
    image_id: UUID = Field(..., description="Unique image ID")
    image_url: str = Field(..., description="Public URL to access image")
    s3_key: str = Field(..., description="S3 object key")
    image_type: str = Field(
        ..., description="Image category: front, back, left, right, interior, damage"
    )
    uploaded_by: UUID = Field(..., description="Driver who uploaded")
    uploaded_at: datetime = Field(..., description="Upload timestamp")
    file_size_bytes: Optional[int] = Field(None, description="File size")


class InspectionImageUploadedEvent(BaseEvent):
    """Event emitted when inspection photo is uploaded."""

    data: InspectionImageUploadedData = Field(..., description="Image upload data")


# =============================================================================
# Extended Approval Events
# =============================================================================


class ApprovalRequestedData(BaseModel):
    """Data payload for approval.requested event (general approval)."""

    approval_id: UUID = Field(..., description="Approval request ID")
    reference_id: str = Field(..., description="Booking reference")
    approval_type: str = Field(
        ..., description="inspection, price_change, additional_service"
    )
    estimated_price: Optional[Decimal] = Field(
        None, description="Estimated or additional price"
    )
    inspection_notes: Optional[str] = Field(None, description="Inspection findings")
    images: List[str] = Field(default=[], description="Supporting image URLs")
    requested_by: UUID = Field(..., description="Driver who requested")
    requested_at: datetime = Field(..., description="Request timestamp")
    expires_at: datetime = Field(..., description="Expiration timestamp (30 min)")
    timeout_minutes: int = Field(default=30, description="Minutes until timeout")


class ApprovalRequestedEvent(BaseEvent):
    """Event emitted when driver requests customer approval."""

    data: ApprovalRequestedData = Field(..., description="Approval request data")


class ApprovalResponseData(BaseModel):
    """Data payload for approval.response event."""

    approval_id: UUID = Field(..., description="Approval request ID")
    reference_id: str = Field(..., description="Booking reference")
    approval_type: str = Field(..., description="Type of approval")
    status: str = Field(..., description="approved or rejected")
    approved: bool = Field(..., description="Whether approved")
    responded_by: UUID = Field(..., description="Customer/admin who responded")
    response_notes: Optional[str] = Field(None, description="Response notes")
    responded_at: datetime = Field(..., description="Response timestamp")
    final_price: Optional[Decimal] = Field(None, description="Final agreed price")


class ApprovalResponseEvent(BaseEvent):
    """Event emitted when customer responds to approval request."""

    data: ApprovalResponseData = Field(..., description="Approval response data")


# =============================================================================
# Rating Events
# =============================================================================


class BookingRatingSubmittedData(BaseModel):
    """Data payload for booking.rating_submitted event."""

    rating_id: UUID = Field(..., description="Rating ID")
    reference_id: str = Field(..., description="Booking reference")
    rating_score: int = Field(..., ge=1, le=5, description="Rating score 1-5")
    review_text: Optional[str] = Field(None, description="Customer review text")
    driver_id: UUID = Field(..., description="Driver/technician being rated")
    rated_by: UUID = Field(..., description="Customer who submitted rating")
    submitted_at: datetime = Field(..., description="Rating submission timestamp")
    service_quality: Optional[int] = Field(
        None, ge=1, le=5, description="Service quality rating"
    )
    timeliness: Optional[int] = Field(None, ge=1, le=5, description="Timeliness rating")
    professionalism: Optional[int] = Field(
        None, ge=1, le=5, description="Professionalism rating"
    )


class BookingRatingSubmittedEvent(BaseEvent):
    """Event emitted when customer submits booking rating."""

    data: BookingRatingSubmittedData = Field(..., description="Rating data")


# =============================================================================
# Exception Events
# =============================================================================


class CustomerNotAvailableData(BaseModel):
    """Data payload for customer.not_available event."""

    reference_id: str = Field(..., description="Booking reference")
    driver_id: UUID = Field(..., description="Driver/technician ID")
    location: LocationCoordinates = Field(..., description="Arrival location")
    reported_at: datetime = Field(..., description="Report timestamp")
    wait_time_minutes: Optional[int] = Field(None, description="How long driver waited")
    contact_attempts: int = Field(
        default=0, description="Number of contact attempts made"
    )
    notes: Optional[str] = Field(None, description="Driver notes")
    next_action: Optional[str] = Field(
        None, description="Recommended next action: reschedule, cancel, wait"
    )


class CustomerNotAvailableEvent(BaseEvent):
    """Event emitted when customer is not available at location."""

    data: CustomerNotAvailableData = Field(..., description="Customer unavailable data")


# =============================================================================
# Event Factory
# =============================================================================

EVENT_TYPE_TO_SCHEMA = {
    # Booking events
    EventType.BOOKING_CREATED: BookingCreatedEvent,
    EventType.BOOKING_STATUS_CHANGED: BookingStatusChangedEvent,
    EventType.BOOKING_CANCELLED: BookingCancelledEvent,
    EventType.BOOKING_TECHNICIAN_ASSIGNED: BookingTechnicianAssignedEvent,
    # Driver step events
    EventType.DRIVER_STEP_UPDATED: DriverStepUpdatedEvent,
    EventType.DRIVER_LOCATION_UPDATED: DriverLocationUpdatedEvent,
    # Quotation events
    EventType.QUOTATION_SENT: QuotationSentEvent,
    EventType.QUOTATION_APPROVED: QuotationApprovedEvent,
    EventType.QUOTATION_REVISION_REQUESTED: QuotationRevisionRequestedEvent,
    # Approval events (price-specific)
    EventType.APPROVAL_PRICE_REQUESTED: ApprovalPriceRequestedEvent,
    EventType.APPROVAL_PRICE_RESPONSE: ApprovalPriceResponseEvent,
    # Payment events
    EventType.PAYMENT_INITIATED: PaymentInitiatedEvent,
    EventType.PAYMENT_CONFIRMED: PaymentConfirmedEvent,
    EventType.PAYMENT_FAILED: PaymentFailedEvent,
    # Service lifecycle events
    EventType.SERVICE_IN_PROGRESS: ServiceInProgressEvent,
    # Driver arrival events
    EventType.DRIVER_ARRIVED: DriverArrivedEvent,
    # Inspection events
    EventType.INSPECTION_STARTED: InspectionStartedEvent,
    EventType.INSPECTION_IMAGE_UPLOADED: InspectionImageUploadedEvent,
    # Approval events (general)
    EventType.APPROVAL_REQUESTED: ApprovalRequestedEvent,
    EventType.APPROVAL_RESPONSE: ApprovalResponseEvent,
    # Rating events
    EventType.BOOKING_RATING_SUBMITTED: BookingRatingSubmittedEvent,
    # Exception events
    EventType.CUSTOMER_NOT_AVAILABLE: CustomerNotAvailableEvent,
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
