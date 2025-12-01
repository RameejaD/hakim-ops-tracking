"""
Event system for real-time communication.
"""

from app.events.schemas import (
    # Base schemas
    BaseEvent,
    EventMetadata,
    ActorRole,
    # Booking events
    BookingCreatedEvent,
    BookingStatusChangedEvent,
    BookingCancelledEvent,
    BookingTechnicianAssignedEvent,
    # Driver step events
    DriverStepUpdatedEvent,
    DriverLocationUpdatedEvent,
    # Quotation events
    QuotationSentEvent,
    QuotationApprovedEvent,
    QuotationRevisionRequestedEvent,
    # Approval events
    ApprovalPriceRequestedEvent,
    ApprovalPriceResponseEvent,
    # Payment events
    PaymentConfirmedEvent,
    PaymentFailedEvent,
    # Event type enum
    EventType,
)
from app.events.publisher import (
    EventPublisher,
    get_publisher,
    publish_event,
    determine_target_rooms,
)

__all__ = [
    # Schemas
    "BaseEvent",
    "EventMetadata",
    "ActorRole",
    "BookingCreatedEvent",
    "BookingStatusChangedEvent",
    "BookingCancelledEvent",
    "BookingTechnicianAssignedEvent",
    "DriverStepUpdatedEvent",
    "DriverLocationUpdatedEvent",
    "QuotationSentEvent",
    "QuotationApprovedEvent",
    "QuotationRevisionRequestedEvent",
    "ApprovalPriceRequestedEvent",
    "ApprovalPriceResponseEvent",
    "PaymentConfirmedEvent",
    "PaymentFailedEvent",
    "EventType",
    # Publisher
    "EventPublisher",
    "get_publisher",
    "publish_event",
    "determine_target_rooms",
]
