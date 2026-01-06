"""
Event Store Service for persistent event storage and retrieval.

Handles:
- Storing events in database
- Retrieving missed events for offline sync
- Tracking event delivery (WebSocket, SQS)
- Event deduplication
"""

import hashlib
from datetime import datetime, timedelta, timezone
from typing import Optional, List, Dict, Any
from uuid import UUID
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, and_, or_, func, delete
from sqlalchemy.exc import IntegrityError

from app.models.event_log import EventLog
from app.core.logging import get_logger

logger = get_logger(__name__)


class EventStoreService:
    """Service for managing persistent event storage."""

    def __init__(self, db: AsyncSession):
        """Initialize event store service with database session."""
        self.db = db

    async def store_event(
        self,
        event_type: str,
        event_data: Dict[str, Any],
        target_rooms: List[str],
        booking_id: Optional[UUID] = None,
        dispatch_id: Optional[UUID] = None,
        actor_id: Optional[UUID] = None,
        actor_role: Optional[str] = None,
        enable_deduplication: bool = True,
        expires_in_days: int = 7,
    ) -> Optional[EventLog]:
        """
        Store an event in the database.

        Args:
            event_type: Type of event (e.g., "dispatch.accepted")
            event_data: Event payload
            target_rooms: List of WebSocket rooms this event targets
            booking_id: Optional booking ID
            dispatch_id: Optional dispatch ID
            actor_id: Optional actor (user) ID
            actor_role: Optional actor role
            enable_deduplication: Whether to generate deduplication ID
            expires_in_days: Days until event expires (default 7 days)

        Returns:
            EventLog: Stored event if successful, None otherwise
        """
        dedup_id: Optional[str] = None
        try:
            # Generate deduplication ID if enabled
            if enable_deduplication and booking_id:
                dedup_id = self._generate_deduplication_id(
                    event_type,
                    booking_id,
                    datetime.now(timezone.utc),
                    actor_role,
                    dispatch_id,
                )

            # Calculate expiration date
            expires_at = datetime.now(timezone.utc) + timedelta(days=expires_in_days)

            # Create event log entry
            event_log = EventLog(
                event_type=event_type,
                event_data=event_data,
                target_rooms=target_rooms,
                booking_id=booking_id,
                dispatch_id=dispatch_id,
                actor_id=actor_id,
                actor_role=actor_role,
                deduplication_id=dedup_id,
                expires_at=expires_at,
                service_source="ops-tracking",
                delivered_to_websocket=[],  # Will be updated after WebSocket delivery
                delivered_to_sqs=[],  # Will be updated after SQS delivery
            )

            self.db.add(event_log)
            await self.db.flush()  # Get event_id without committing

            logger.info(
                f"📝 Stored event {event_type} in database: event_id={event_log.event_id}, "
                f"booking_id={booking_id}, dedup_id={dedup_id}"
            )

            return event_log

        except IntegrityError:
            # Duplicate event (deduplication ID already exists)
            await self.db.rollback()
            logger.warning(
                f"⚠️  Duplicate event {event_type} detected (dedup_id={dedup_id}), skipping storage"
            )
            return None

        except Exception as e:
            await self.db.rollback()
            logger.error(f"❌ Failed to store event {event_type}: {e}", exc_info=True)
            return None

    async def mark_delivered_to_websocket(
        self, event_id: UUID, delivered_rooms: List[str]
    ) -> bool:
        """
        Mark event as delivered via WebSocket to specific rooms.

        Args:
            event_id: Event ID
            delivered_rooms: List of rooms that received the event

        Returns:
            bool: True if update successful
        """
        try:
            result = await self.db.execute(
                select(EventLog).where(EventLog.event_id == event_id)
            )
            event_log = result.scalar_one_or_none()

            if not event_log:
                logger.warning(
                    f"Event {event_id} not found for WebSocket delivery tracking"
                )
                return False

            # Update delivered rooms (merge with existing)
            current_delivered = event_log.delivered_to_websocket or []
            updated_delivered = list(set(current_delivered + delivered_rooms))
            event_log.delivered_to_websocket = updated_delivered

            await self.db.commit()

            logger.debug(
                f"✅ Marked event {event_id} as delivered to WebSocket rooms: {delivered_rooms}"
            )
            return True

        except Exception as e:
            await self.db.rollback()
            logger.error(f"Failed to mark WebSocket delivery for event {event_id}: {e}")
            return False

    async def mark_delivered_to_sqs(
        self, event_id: UUID, delivered_users: List[str]
    ) -> bool:
        """
        Mark event as delivered via SQS to specific users/rooms.

        Args:
            event_id: Event ID
            delivered_users: List of users/rooms that received event via SQS

        Returns:
            bool: True if update successful
        """
        try:
            result = await self.db.execute(
                select(EventLog).where(EventLog.event_id == event_id)
            )
            event_log = result.scalar_one_or_none()

            if not event_log:
                logger.warning(f"Event {event_id} not found for SQS delivery tracking")
                return False

            # Update delivered users (merge with existing)
            current_delivered = event_log.delivered_to_sqs or []
            updated_delivered = list(set(current_delivered + delivered_users))
            event_log.delivered_to_sqs = updated_delivered

            await self.db.commit()

            logger.debug(
                f"✅ Marked event {event_id} as delivered to SQS: {delivered_users}"
            )
            return True

        except Exception as e:
            await self.db.rollback()
            logger.error(f"Failed to mark SQS delivery for event {event_id}: {e}")
            return False

    async def get_events_since(
        self,
        user_id: UUID,
        user_type: str,
        since_timestamp: datetime,
        limit: int = 50,
        include_critical_only: bool = False,
    ) -> List[EventLog]:
        """
        Get events for a user since a specific timestamp (for offline sync).

        Args:
            user_id: User ID
            user_type: Type of user (driver, customer, admin)
            since_timestamp: Get events after this timestamp
            limit: Maximum number of events to return
            include_critical_only: If True, only return critical events

        Returns:
            List of EventLog objects
        """
        try:
            # Build target room patterns for this user
            room_patterns = self._get_room_patterns_for_user(user_id, user_type)

            # Build query
            query = select(EventLog).where(
                and_(
                    EventLog.created_at > since_timestamp,
                    EventLog.expires_at > datetime.now(timezone.utc),  # Not expired
                    # Event targets this user's rooms
                    or_(
                        *[
                            EventLog.target_rooms.contains([pattern])
                            for pattern in room_patterns
                        ]
                    ),
                )
            )

            # Filter for critical events if requested
            if include_critical_only:
                critical_types = self._get_critical_event_types()
                query = query.where(EventLog.event_type.in_(critical_types))

            # Order by timestamp and limit
            query = query.order_by(EventLog.created_at.asc()).limit(limit)

            result = await self.db.execute(query)
            events = result.scalars().all()

            logger.info(
                f"📬 Retrieved {len(events)} events for {user_type}:{user_id} since {since_timestamp}"
            )

            return list(events)

        except Exception as e:
            logger.error(
                f"Failed to get events for {user_type}:{user_id}: {e}", exc_info=True
            )
            return []

    async def get_booking_events(
        self, booking_id: UUID, limit: int = 100, offset: int = 0
    ) -> tuple[List[EventLog], int]:
        """
        Get all events for a specific booking (event history).

        Args:
            booking_id: Booking ID
            limit: Maximum number of events to return
            offset: Pagination offset

        Returns:
            Tuple of (events list, total count)
        """
        try:
            # Get total count
            count_query = select(func.count()).where(EventLog.booking_id == booking_id)
            count_result = await self.db.execute(count_query)
            total = count_result.scalar() or 0

            # Get events
            query = (
                select(EventLog)
                .where(EventLog.booking_id == booking_id)
                .order_by(EventLog.created_at.asc())
                .limit(limit)
                .offset(offset)
            )

            result = await self.db.execute(query)
            events = result.scalars().all()

            logger.info(
                f"📋 Retrieved {len(events)} events for booking {booking_id} (total: {total})"
            )

            return list(events), total

        except Exception as e:
            logger.error(f"Failed to get booking events: {e}", exc_info=True)
            return [], 0

    async def acknowledge_events(
        self, event_ids: List[UUID], user_id: UUID, user_type: str
    ) -> int:
        """
        Acknowledge events as received by user (for tracking).

        Args:
            event_ids: List of event IDs to acknowledge
            user_id: User ID
            user_type: User type

        Returns:
            int: Number of events acknowledged
        """
        try:
            user_identifier = f"{user_type}:{user_id}"
            acknowledged_count = 0

            for event_id in event_ids:
                result = await self.db.execute(
                    select(EventLog).where(EventLog.event_id == event_id)
                )
                event_log = result.scalar_one_or_none()

                if event_log:
                    # Add user to delivered list if not already there
                    if user_identifier not in event_log.delivered_to_websocket:
                        delivered = event_log.delivered_to_websocket or []
                        delivered.append(user_identifier)
                        event_log.delivered_to_websocket = delivered
                        acknowledged_count += 1

            await self.db.commit()

            logger.info(
                f"✅ Acknowledged {acknowledged_count} events for {user_type}:{user_id}"
            )

            return acknowledged_count

        except Exception as e:
            await self.db.rollback()
            logger.error(f"Failed to acknowledge events: {e}", exc_info=True)
            return 0

    async def cleanup_expired_events(self, batch_size: int = 1000) -> int:
        """
        Delete expired events from database (cleanup job).

        Args:
            batch_size: Number of events to delete per batch

        Returns:
            int: Number of events deleted
        """
        try:
            result = await self.db.execute(
                delete(EventLog)
                .where(EventLog.expires_at < datetime.now(timezone.utc))
                .execution_options(synchronize_session=False)
            )

            deleted_count = result.rowcount
            await self.db.commit()

            if deleted_count > 0:
                logger.info(f"🗑️  Cleaned up {deleted_count} expired events")

            return deleted_count

        except Exception as e:
            await self.db.rollback()
            logger.error(f"Failed to cleanup expired events: {e}", exc_info=True)
            return 0

    # =====================================================================
    # HELPER METHODS
    # =====================================================================

    @staticmethod
    def _generate_deduplication_id(
        event_type: str,
        booking_id: UUID,
        timestamp: datetime,
        actor_role: Optional[str] = None,
        dispatch_id: Optional[UUID] = None,
    ) -> str:
        """
        Generate deduplication ID for an event.

        Uses hash of (event_type + booking_id + timestamp_minute + actor_role + dispatch_id)
        to deduplicate events within the same minute.

        Including actor_role allows the same event type (e.g., service.completed) to be stored
        multiple times for the same booking if triggered by different actors (e.g., customer vs driver).

        Including dispatch_id allows the same event type from the same actor to be stored
        multiple times if they're for different dispatches (e.g., booking has multiple dispatches).

        This is important for scenarios where:
        1. Customer confirms car received (actor_role=customer, dispatch_id=X)
        2. Driver completes dispatch (actor_role=driver, dispatch_id=X)
        3. Customer confirms again for different dispatch (actor_role=customer, dispatch_id=Y)
        All should be stored as separate events.

        Args:
            event_type: Type of event
            booking_id: Booking ID
            timestamp: Event timestamp
            actor_role: Optional actor role (customer, driver, admin, etc.)
            dispatch_id: Optional dispatch ID (for dispatch-related events)

        Returns:
            str: Deduplication ID (SHA256 hash)
        """
        # Round timestamp to minute
        timestamp_minute = timestamp.replace(second=0, microsecond=0)

        # Create unique string - include actor_role and dispatch_id to distinguish events
        # This allows:
        # - Same event type from different actors to be stored separately
        # - Same event type from same actor but different dispatches to be stored separately
        actor_role_str = actor_role or "unknown"
        dispatch_id_str = str(dispatch_id) if dispatch_id else "no_dispatch"
        unique_str = f"{event_type}:{booking_id}:{timestamp_minute.isoformat()}:{actor_role_str}:{dispatch_id_str}"

        # Generate SHA256 hash
        dedup_id = hashlib.sha256(unique_str.encode()).hexdigest()

        return dedup_id

    @staticmethod
    def _get_room_patterns_for_user(user_id: UUID, user_type: str) -> List[str]:
        """
        Get WebSocket room patterns that this user should receive.

        Args:
            user_id: User ID
            user_type: Type of user (driver, customer, admin)

        Returns:
            List of room patterns
        """
        if user_type == "driver":
            return [
                f"driver:{user_id}",
                "admin:dashboard:dispatches",  # Drivers also see admin dispatch board
            ]
        elif user_type == "customer":
            return [
                f"customer:{user_id}",
            ]
        elif user_type == "admin":
            return [
                "admin:dashboard:bookings",
                "admin:dashboard:dispatches",
                "admin:dashboard:payments",
            ]
        else:
            return []

    @staticmethod
    def _get_critical_event_types() -> List[str]:
        """
        Get list of critical event types that require immediate attention.

        Returns:
            List of event type strings
        """
        return [
            "dispatch.created",  # New dispatch assigned
            "dispatch.driver_cancelled",  # Driver cancelled
            "booking.cancelled",  # Booking cancelled
            "payment.confirmed",  # Payment received
            "payment.failed",  # Payment failed
        ]

    def _is_critical_event(self, event_type: str) -> bool:
        """Check if an event type is critical."""
        return event_type in self._get_critical_event_types()
