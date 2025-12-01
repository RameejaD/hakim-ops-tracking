"""
Event publisher for SNS/Redis pub-sub.
Supports both AWS SNS (production) and local Redis pub/sub (development).
"""

import json
import logging
from datetime import datetime, timezone
from typing import Optional, Any
from uuid import UUID, uuid4

import redis.asyncio as redis

from app.core.config import settings
from app.events.schemas import (
    BaseEvent,
    EventType,
    EventMetadata,
    ActorRole,
)

logger = logging.getLogger(__name__)

# Redis client for local mode
_redis_client: Optional[redis.Redis] = None


class UUIDEncoder(json.JSONEncoder):
    """JSON encoder that handles UUID and datetime objects."""

    def default(self, o: Any) -> Any:  # type: ignore[override]
        if isinstance(o, UUID):
            return str(o)
        if isinstance(o, datetime):
            return o.isoformat()
        return super().default(o)


async def get_redis_client() -> redis.Redis:
    """Get or create Redis client for pub/sub."""
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=settings.HOST,
            port=settings.PORT,
            db=settings.DB,
            decode_responses=True,
        )
    return _redis_client


async def close_redis_client() -> None:
    """Close Redis client connection."""
    global _redis_client
    if _redis_client is not None:
        await _redis_client.close()
        _redis_client = None


class EventPublisher:
    """
    Event publisher that supports both SNS and Redis pub/sub.
    Uses Redis in local/development mode for easier testing.
    """

    def __init__(self):
        self._sns_client: Optional[Any] = None
        self._initialized = False

    async def _get_sns_client(self):
        """Lazy initialization of SNS client with IAM role-based authentication."""
        if self._sns_client is None and not settings.EVENTS_LOCAL_MODE:
            try:
                import aioboto3

                session = aioboto3.Session()
                # Use IAM role-based auth - boto3 auto-discovers credentials from:
                # 1. Environment variables (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY)
                # 2. AWS credentials file (~/.aws/credentials)
                # 3. IAM instance role (for EC2/ECS)
                self._sns_client = await session.client(
                    "sns",
                    region_name=settings.AWS_REGION,
                ).__aenter__()
            except ImportError:
                logger.warning("aioboto3 not installed, falling back to local mode")
        return self._sns_client

    def _get_topic_arn(self, event_type: EventType) -> str:
        """Get the SNS topic ARN for an event type."""
        # Map event types to topics
        if event_type.value.startswith("booking.") or event_type.value.startswith(
            "quotation."
        ):
            return settings.SNS_BOOKING_EVENTS_TOPIC_ARN
        elif event_type.value.startswith("driver.") or event_type.value.startswith(
            "approval."
        ):
            return settings.SNS_DRIVER_EVENTS_TOPIC_ARN
        elif event_type.value.startswith("payment."):
            return settings.SNS_PAYMENT_EVENTS_TOPIC_ARN
        else:
            return settings.SNS_BOOKING_EVENTS_TOPIC_ARN  # Default

    def _get_redis_channel(self, event_type: EventType, booking_id: UUID) -> str:
        """Get the Redis channel for an event type."""
        return f"events:{booking_id}:{event_type.value}"

    async def publish(
        self,
        event: BaseEvent,
        target_rooms: Optional[list[str]] = None,
    ) -> bool:
        """
        Publish an event to SNS or Redis pub/sub.

        Args:
            event: The event to publish
            target_rooms: Optional list of WebSocket rooms to target

        Returns:
            True if published successfully, False otherwise
        """
        if not settings.EVENTS_ENABLED:
            logger.debug(
                f"Events disabled, skipping publish: {event.metadata.event_type}"
            )
            return False

        try:
            event_data = event.model_dump(mode="json")

            # Add target rooms to the message
            message = {
                "event": event_data,
                "target_rooms": target_rooms or [],
                "published_at": datetime.now(timezone.utc).isoformat(),
            }

            message_json = json.dumps(message, cls=UUIDEncoder)

            if settings.EVENTS_LOCAL_MODE:
                # Use Redis pub/sub for local development
                return await self._publish_to_redis(event, message_json, target_rooms)
            else:
                # Use SNS for production
                return await self._publish_to_sns(event, message_json)

        except Exception as e:
            logger.error(f"Failed to publish event: {e}", exc_info=True)
            return False

    async def _publish_to_redis(
        self,
        event: BaseEvent,
        message_json: str,
        target_rooms: Optional[list[str]] = None,
    ) -> bool:
        """Publish event to Redis pub/sub."""
        try:
            client = await get_redis_client()

            # Publish to event-specific channel
            channel = self._get_redis_channel(
                EventType(event.metadata.event_type),
                event.metadata.booking_id,
            )
            await client.publish(channel, message_json)

            # Also publish to a global events channel for the booking
            global_channel = f"events:booking:{event.metadata.booking_id}"
            await client.publish(global_channel, message_json)

            # Publish to target rooms if specified
            if target_rooms:
                for room in target_rooms:
                    room_channel = f"room:{room}"
                    await client.publish(room_channel, message_json)

            logger.debug(f"Published event to Redis: {event.metadata.event_type}")
            return True

        except Exception as e:
            logger.error(f"Failed to publish to Redis: {e}", exc_info=True)
            return False

    async def _publish_to_sns(self, event: BaseEvent, message_json: str) -> bool:
        """Publish event to AWS SNS."""
        try:
            sns_client = await self._get_sns_client()
            if sns_client is None:
                logger.warning("SNS client not available, skipping publish")
                return False

            topic_arn = self._get_topic_arn(EventType(event.metadata.event_type))
            if not topic_arn:
                logger.warning(
                    f"No topic ARN configured for event type: {event.metadata.event_type}"
                )
                return False

            # Publish to SNS with message attributes for filtering
            await sns_client.publish(
                TopicArn=topic_arn,
                Message=message_json,
                MessageAttributes={
                    "event_type": {
                        "DataType": "String",
                        "StringValue": event.metadata.event_type,
                    },
                    "booking_id": {
                        "DataType": "String",
                        "StringValue": str(event.metadata.booking_id),
                    },
                    "actor_role": {
                        "DataType": "String",
                        "StringValue": event.metadata.actor_role,
                    },
                },
            )

            logger.debug(f"Published event to SNS: {event.metadata.event_type}")
            return True

        except Exception as e:
            logger.error(f"Failed to publish to SNS: {e}", exc_info=True)
            return False

    async def close(self) -> None:
        """Clean up resources."""
        if self._sns_client is not None:
            await self._sns_client.__aexit__(None, None, None)
            self._sns_client = None


# Global publisher instance
_publisher: Optional[EventPublisher] = None


def get_publisher() -> EventPublisher:
    """Get the global event publisher instance."""
    global _publisher
    if _publisher is None:
        _publisher = EventPublisher()
    return _publisher


async def publish_event(
    event_type: EventType,
    booking_id: UUID,
    actor_id: UUID,
    actor_role: ActorRole,
    data: dict,
    target_rooms: Optional[list[str]] = None,
    synced_from_offline: bool = False,
    original_timestamp: Optional[datetime] = None,
) -> bool:
    """
    Convenience function to create and publish an event.

    Args:
        event_type: Type of the event
        booking_id: Related booking ID
        actor_id: User who triggered the event
        actor_role: Role of the actor
        data: Event-specific data payload
        target_rooms: Optional WebSocket rooms to target
        synced_from_offline: Whether this is an offline sync
        original_timestamp: Original timestamp if offline sync

    Returns:
        True if published successfully
    """
    from app.events.schemas import EVENT_TYPE_TO_SCHEMA

    # Get the appropriate event schema class
    schema_class = EVENT_TYPE_TO_SCHEMA.get(event_type)
    if not schema_class:
        logger.error(f"No schema found for event type: {event_type}")
        return False

    # Create metadata
    metadata = EventMetadata(
        event_id=uuid4(),
        event_type=event_type,
        timestamp=datetime.now(timezone.utc),
        actor_id=actor_id,
        actor_role=actor_role,
        booking_id=booking_id,
        synced_from_offline=synced_from_offline,
        original_timestamp=original_timestamp,
    )

    # Create the event
    try:
        event = schema_class(metadata=metadata, data=data)
    except Exception as e:
        logger.error(f"Failed to create event: {e}", exc_info=True)
        return False

    # Publish
    publisher = get_publisher()
    return await publisher.publish(event, target_rooms)


async def determine_target_rooms(
    booking_id: UUID,
    event_type: EventType,
    include_admin: bool = True,
) -> list[str]:
    """
    Determine target WebSocket rooms based on event type.

    Args:
        booking_id: The booking ID
        event_type: Type of the event
        include_admin: Whether to include admin dashboard rooms

    Returns:
        List of room names to target
    """
    rooms = []

    # Per-booking rooms
    if event_type in [
        EventType.BOOKING_STATUS_CHANGED,
        EventType.DRIVER_STEP_UPDATED,
        EventType.DRIVER_LOCATION_UPDATED,
    ]:
        # Broadcast to all parties for this booking
        rooms.append(f"booking:{booking_id}:all")
    elif event_type in [
        EventType.QUOTATION_SENT,
        EventType.APPROVAL_PRICE_REQUESTED,
    ]:
        # Customer-specific
        rooms.append(f"booking:{booking_id}:customer")
    elif event_type in [
        EventType.QUOTATION_APPROVED,
        EventType.QUOTATION_REVISION_REQUESTED,
        EventType.APPROVAL_PRICE_RESPONSE,
    ]:
        # Driver-specific
        rooms.append(f"booking:{booking_id}:driver")
    else:
        # Default to all parties
        rooms.append(f"booking:{booking_id}:all")

    # Admin dashboard rooms
    if include_admin:
        if event_type.value.startswith("booking."):
            rooms.append("admin:dashboard:bookings")
        elif event_type.value.startswith("approval."):
            rooms.append("admin:dashboard:approvals")
        elif event_type.value.startswith("driver."):
            rooms.append("admin:dashboard:drivers")
        elif event_type.value.startswith("payment."):
            rooms.append(
                "admin:dashboard:bookings"
            )  # Payment updates go to bookings dashboard

    return rooms
