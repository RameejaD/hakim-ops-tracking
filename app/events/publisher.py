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

    def _validate_event(self, event: BaseEvent) -> tuple[bool, Optional[str]]:
        """
        Validate event data before publishing.

        Args:
            event: The event to validate

        Returns:
            Tuple of (is_valid, error_message)
        """
        try:
            # Pydantic validation happens during object creation,
            # but let's do additional checks

            # Ensure event_id is present
            if not event.metadata.event_id:
                return False, "Event ID is missing"

            # Ensure event_type is valid
            if not event.metadata.event_type:
                return False, "Event type is missing"

            # Validate event_type is in known types
            from app.events.schemas import EVENT_TYPE_TO_SCHEMA

            if EventType(event.metadata.event_type) not in EVENT_TYPE_TO_SCHEMA:
                return False, f"Unknown event type: {event.metadata.event_type}"

            # Ensure booking_id is present for most events
            if not event.metadata.booking_id:
                # Some events might not require booking_id, but log a warning
                logger.warning(f"Event {event.metadata.event_type} has no booking_id")

            # All checks passed
            return True, None

        except Exception as e:
            return False, f"Validation error: {str(e)}"

    async def publish(
        self,
        event: BaseEvent,
        target_rooms: Optional[list[str]] = None,
    ) -> bool:
        """
        Publish an event using triple-write strategy:
        1. Enqueue for background processing (PostgreSQL + SNS)
        2. Publish to Redis for real-time WebSocket delivery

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

        # Validate event before publishing
        is_valid, error_msg = self._validate_event(event)
        if not is_valid:
            logger.error(f"Event validation failed: {error_msg}")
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

            # =========================================================
            # WRITE 1: Enqueue for Background Processing (DB + SNS)
            # =========================================================
            try:
                from app.workers.event_persister import enqueue_event

                event_payload = {
                    "event_type": event.metadata.event_type,
                    "event_data": {
                        **event_data.get("data", {}),
                        "event_id": str(
                            event.metadata.event_id
                        ),  # Include event_id for deduplication
                    },
                    "target_rooms": target_rooms or [],
                    "booking_id": str(event.metadata.booking_id)
                    if event.metadata.booking_id
                    else None,
                    "dispatch_id": str(event.metadata.dispatch_id)
                    if event.metadata.dispatch_id
                    else None,
                    "actor_id": str(event.metadata.actor_id)
                    if event.metadata.actor_id
                    else None,
                    "actor_role": event.metadata.actor_role,
                    "enqueued_at": datetime.now(timezone.utc).isoformat(),
                }

                await enqueue_event(event_payload)
                logger.info(
                    f"📥 [1/2] Enqueued event for background processing: {event.metadata.event_type}"
                )

            except Exception as e:
                logger.error(f"❌ [1/2] Failed to enqueue event: {e}", exc_info=True)
                # Continue with Redis even if enqueue fails

            # =========================================================
            # WRITE 2: Publish to Redis (WebSocket real-time)
            # =========================================================
            if settings.EVENTS_LOCAL_MODE:
                # Use Redis pub/sub for local development
                return await self._publish_to_redis(event, message_json, target_rooms)
            else:
                # Use SNS for production (optional - can keep Redis only)
                redis_result = await self._publish_to_redis(
                    event, message_json, target_rooms
                )
                # SNS is now handled by background worker, so just return Redis result
                return redis_result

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
        import time

        start_time = time.perf_counter()

        try:
            redis_connect_start = time.perf_counter()
            client = await get_redis_client()
            redis_connect_time = (time.perf_counter() - redis_connect_start) * 1000

            # Publish once to booking-specific channel with target_rooms
            # The Redis subscriber will distribute to all target rooms (no duplication)
            channel = f"events:booking:{event.metadata.booking_id}"

            publish_start = time.perf_counter()
            receivers = await client.publish(channel, message_json)
            publish_time = (time.perf_counter() - publish_start) * 1000

            total_time = (time.perf_counter() - start_time) * 1000

            logger.info(
                f"📡 [2/2] Redis pub/sub: {event.metadata.event_type} → '{channel}' | "
                f"Connect: {redis_connect_time:.2f}ms, Publish: {publish_time:.2f}ms, "
                f"Total: {total_time:.2f}ms | Receivers: {receivers}, Target rooms: {len(target_rooms or [])}"
            )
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
    dispatch_id: Optional[UUID] = None,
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
        dispatch_id: Optional related dispatch ID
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
        dispatch_id=dispatch_id,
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


async def _get_driver_id_for_booking(booking_id: UUID) -> Optional[UUID]:
    """
    Get the driver's personnel ID for a booking by fetching the active dispatch.

    Returns:
        Personnel ID (UUID) if found, None otherwise
    """
    try:
        import httpx
        from app.core.config import settings

        base_url = getattr(
            settings,
            "BOOKING_ENGAGEMENT_BASE_URL",
            "http://localhost:8001/bookings/v1",
        )

        async with httpx.AsyncClient(timeout=2.0) as client:
            response = await client.get(f"{base_url}/dispatches/booking/{booking_id}")
            if response.status_code == 200:
                dispatch = response.json()
                driver_id = dispatch.get("driver_id")
                return UUID(driver_id) if driver_id else None
    except Exception as e:
        logger.debug(f"Could not fetch driver_id for booking {booking_id}: {e}")
    return None


async def determine_target_rooms(
    booking_id: UUID,
    event_type: EventType,
    include_admin: bool = True,
    company_id: Optional[UUID] = None,
) -> list[str]:
    """
    Determine target WebSocket rooms based on event type.

    Args:
        booking_id: The booking ID
        event_type: Type of the event
        include_admin: Whether to include admin dashboard rooms
        company_id: Optional company ID for B2B bookings

    Returns:
        List of room names to target
    """
    rooms = []

    # For driver events, try to get driver's personnel ID to send to their personal room
    driver_id = None
    driver_event_types = [
        EventType.DRIVER_STEP_UPDATED,
        EventType.DISPATCH_CREATED,
        EventType.DISPATCH_ACCEPTED,
        EventType.QUOTATION_APPROVED,
        EventType.QUOTATION_REVISION_REQUESTED,
        EventType.APPROVAL_PRICE_RESPONSE,
        EventType.APPROVAL_RESPONSE,
    ]
    if event_type in driver_event_types:
        driver_id = await _get_driver_id_for_booking(booking_id)

    # Per-booking rooms based on event types
    # Events that go to all parties (customer + driver)
    if event_type in [
        EventType.BOOKING_STATUS_CHANGED,
        EventType.BOOKING_CREATED,
        EventType.DRIVER_LOCATION_UPDATED,
        EventType.SERVICE_STARTED,
        EventType.SERVICE_IN_PROGRESS,
        EventType.SERVICE_COMPLETED,
        EventType.DRIVER_ARRIVED,
        EventType.PAYMENT_CONFIRMED,
        EventType.PAYMENT_FAILED,
    ]:
        # Broadcast to all parties for this booking
        rooms.append(f"booking:{booking_id}:all")

    # Driver step events - send to customer and driver separately
    elif event_type == EventType.DRIVER_STEP_UPDATED:
        rooms.append(f"booking:{booking_id}:customer")
        rooms.append(f"booking:{booking_id}:driver")
        if driver_id:
            rooms.append(f"driver:{driver_id}")  # Also send to driver's personal room

    # Events for customer only
    elif event_type in [
        EventType.QUOTATION_SENT,
        EventType.APPROVAL_PRICE_REQUESTED,
        EventType.APPROVAL_REQUESTED,
        EventType.INSPECTION_STARTED,
        EventType.INSPECTION_IMAGE_UPLOADED,
        EventType.PAYMENT_INITIATED,
    ]:
        # Customer-specific events
        rooms.append(f"booking:{booking_id}:customer")

    # Events for driver only
    elif event_type in [
        EventType.DISPATCH_CREATED,
        EventType.DISPATCH_ACCEPTED,
        EventType.QUOTATION_APPROVED,
        EventType.QUOTATION_REVISION_REQUESTED,
        EventType.APPROVAL_PRICE_RESPONSE,
        EventType.APPROVAL_RESPONSE,
    ]:
        # Driver-specific events
        rooms.append(f"booking:{booking_id}:driver")
        if driver_id:
            rooms.append(f"driver:{driver_id}")  # Also send to driver's personal room

    # Admin-only events (exceptions, issues)
    elif event_type in [
        EventType.CUSTOMER_NOT_AVAILABLE,
        EventType.DISPATCH_REJECTED,
        EventType.DISPATCH_CANCELLED,
    ]:
        # Only admin should see these events initially
        pass  # Will be added to admin rooms below

    # Rating events (admin only)
    elif event_type in [EventType.BOOKING_RATING_SUBMITTED]:
        # Admin dashboard only
        pass  # Will be added to admin rooms below

    else:
        # Default to all parties for unknown event types
        rooms.append(f"booking:{booking_id}:all")

    # Admin dashboard rooms
    if include_admin:
        if event_type.value.startswith("booking."):
            rooms.append("admin:dashboard:bookings")
        elif event_type.value.startswith("dispatch."):
            rooms.append(
                "admin:dashboard:bookings"
            )  # Dispatch events to bookings dashboard
        elif event_type.value.startswith("approval."):
            rooms.append("admin:dashboard:approvals")
        elif event_type.value.startswith("driver."):
            # Driver events go to bookings dashboard only (avoid duplicates)
            rooms.append("admin:dashboard:bookings")  # Admin monitors booking progress
        elif event_type.value.startswith("payment."):
            rooms.append(
                "admin:dashboard:bookings"
            )  # Payment updates to bookings dashboard
        elif event_type.value.startswith("inspection."):
            rooms.append(
                "admin:dashboard:bookings"
            )  # Inspection events to bookings dashboard
        elif event_type.value.startswith("service."):
            rooms.append(
                "admin:dashboard:bookings"
            )  # Service events to bookings dashboard

    # Company room for B2B bookings
    if company_id:
        company_room = f"company:{company_id}:bookings"
        rooms.append(company_room)
        logger.info(
            f"✅ Added company room to target_rooms: {company_room} (event_type={event_type.value}, booking_id={booking_id})"
        )
    else:
        logger.debug(
            f"No company_id provided, skipping company room (event_type={event_type.value}, booking_id={booking_id})"
        )

    logger.info(
        f"Final target_rooms for {event_type.value}: {rooms} (company_id={company_id})"
    )
    return rooms
