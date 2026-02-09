"""
Driver reconnection event publisher.

Publishes driver reconnection events to SNS/SQS when a driver's WebSocket
connection is lost and needs to be reconnected.
"""

import logging
from uuid import UUID
from datetime import datetime, timezone
from typing import Optional

from app.events.schemas import EventType
from app.core.aws_messaging import publish_event_to_sns

logger = logging.getLogger(__name__)


async def publish_driver_reconnect_event(
    driver_id: UUID,
    reason: str,  # "socket_disconnect" | "timeout" | "manual"
    booking_id: Optional[UUID] = None,
) -> bool:
    """
    Publish driver reconnection event to SNS.

    Args:
        driver_id: Driver UUID
        reason: Reason for reconnection
        booking_id: Optional booking ID if reconnection is booking-specific

    Returns:
        True if published successfully
    """
    # Generate unique event ID
    timestamp = int(datetime.now(timezone.utc).timestamp())
    event_id = f"{driver_id}_{timestamp}"

    event_data = {
        "event_id": event_id,
        "driver_id": str(driver_id),
        "reason": reason,
        "triggered_at": timestamp,
        "booking_id": str(booking_id) if booking_id else None,
    }

    # Determine target rooms
    target_rooms = [f"driver:{driver_id}"]
    if booking_id:
        target_rooms.append(f"booking:{booking_id}:driver")

    # Publish to SNS (will fan out to SQS queues)
    success = publish_event_to_sns(
        event_type=EventType.DRIVER_RECONNECT_REQUIRED.value,  # Convert enum to string
        event_data={**event_data, "target_rooms": target_rooms},
        booking_id=booking_id,
    )

    if success:
        logger.info(
            f"Published driver reconnection event: {event_id} for driver {driver_id} "
            f"(reason: {reason})"
        )

    return success
