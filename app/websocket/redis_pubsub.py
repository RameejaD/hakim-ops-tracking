"""
Redis pub/sub handler for cross-instance WebSocket synchronization.

When running multiple instances of the WebSocket server, Redis pub/sub
ensures that events are broadcast to all connected clients regardless
of which instance they're connected to.
"""

import asyncio
import json
import logging
from typing import Optional

import redis.asyncio as redis

from app.core.config import settings
from app.websocket.manager import get_websocket_manager

logger = logging.getLogger(__name__)

# Global Redis clients
_redis_subscriber: Optional[redis.Redis] = None
_pubsub: Optional[redis.client.PubSub] = None
_listener_task: Optional[asyncio.Task] = None


async def get_redis_subscriber() -> redis.Redis:
    """Get or create Redis client for subscriptions."""
    global _redis_subscriber
    if _redis_subscriber is None:
        _redis_subscriber = redis.Redis(
            host=settings.HOST,
            port=settings.PORT,
            db=settings.DB,
            decode_responses=True,
        )
    return _redis_subscriber


async def start_redis_listener() -> None:
    """
    Start the Redis pub/sub listener.

    This should be called during application startup to begin
    listening for events from other instances.
    """
    global _pubsub, _listener_task

    if _listener_task is not None:
        logger.warning("Redis listener already running")
        return

    try:
        client = await get_redis_subscriber()
        _pubsub = client.pubsub()

        # Subscribe to event channels
        # room:* channels for targeted room broadcasts
        # events:booking:* for booking-specific events
        await _pubsub.psubscribe(
            "room:*",
            "events:booking:*",
        )

        logger.info("Redis pub/sub listener started")

        # Start the listener task
        _listener_task = asyncio.create_task(_listen_for_messages())

    except Exception as e:
        logger.error(f"Failed to start Redis listener: {e}", exc_info=True)
        raise


async def stop_redis_listener() -> None:
    """Stop the Redis pub/sub listener and clean up."""
    global _pubsub, _listener_task, _redis_subscriber

    if _listener_task is not None:
        _listener_task.cancel()
        try:
            await _listener_task
        except asyncio.CancelledError:
            pass
        _listener_task = None

    if _pubsub is not None:
        await _pubsub.punsubscribe()
        await _pubsub.close()
        _pubsub = None

    if _redis_subscriber is not None:
        await _redis_subscriber.close()
        _redis_subscriber = None

    logger.info("Redis pub/sub listener stopped")


async def _listen_for_messages() -> None:
    """
    Background task that listens for Redis pub/sub messages
    and broadcasts them to local WebSocket connections.
    """
    global _pubsub
    import time

    if _pubsub is None:
        return

    manager = get_websocket_manager()

    try:
        async for message in _pubsub.listen():
            message_start = time.perf_counter()

            if message["type"] not in ("pmessage", "message"):
                continue

            try:
                channel = message.get("channel", "")
                data = message.get("data", "")

                if not data or not isinstance(data, str):
                    continue

                # Parse the message
                parse_start = time.perf_counter()
                try:
                    parsed = json.loads(data)
                except json.JSONDecodeError:
                    logger.warning(f"Invalid JSON in Redis message: {data[:100]}")
                    continue
                parse_time = (time.perf_counter() - parse_start) * 1000

                # Extract event and target rooms
                event_data = parsed.get("event", {})
                target_rooms = parsed.get("target_rooms", [])

                if not event_data:
                    continue

                # Build the WebSocket message
                build_start = time.perf_counter()
                ws_message = {
                    "type": "event",
                    "event_type": event_data.get("metadata", {}).get("event_type"),
                    "data": event_data,
                    "timestamp": parsed.get("published_at"),
                }
                build_time = (time.perf_counter() - build_start) * 1000

                # Broadcast to target rooms with deduplication
                if target_rooms:
                    logger.info(
                        f"🔔 Received event {ws_message.get('event_type')} for rooms: {target_rooms} | "
                        f"Parse: {parse_time:.2f}ms, Build: {build_time:.2f}ms"
                    )
                    broadcast_start = time.perf_counter()
                    sent = await manager.send_event_to_rooms_with_deduplication(
                        target_rooms, ws_message
                    )
                    broadcast_time = (time.perf_counter() - broadcast_start) * 1000
                    total_time = (time.perf_counter() - message_start) * 1000

                    logger.info(
                        f"📤 Broadcast event to {sent} connections via {len(target_rooms)} rooms | "
                        f"Broadcast: {broadcast_time:.2f}ms, Total: {total_time:.2f}ms"
                    )
                else:
                    # If no specific rooms, try to extract from channel
                    if channel.startswith("room:"):
                        room = channel[5:]  # Remove "room:" prefix
                        sent = await manager.send_to_room(room, ws_message)
                        logger.debug(
                            f"Broadcast event to room {room}: {sent} connections"
                        )
                    elif channel.startswith("events:booking:"):
                        # Broadcast to all rooms for this booking
                        booking_id = channel.split(":")[-1]
                        rooms = [
                            f"booking:{booking_id}:all",
                            f"booking:{booking_id}:customer",
                            f"booking:{booking_id}:driver",
                        ]
                        sent = await manager.send_to_rooms(rooms, ws_message)
                        logger.debug(f"Broadcast booking event to {sent} connections")

            except Exception as e:
                logger.error(f"Error processing Redis message: {e}", exc_info=True)

    except asyncio.CancelledError:
        logger.info("Redis listener cancelled")
    except Exception as e:
        logger.error(f"Redis listener error: {e}", exc_info=True)


async def publish_to_redis(
    channel: str,
    message: dict,
) -> bool:
    """
    Publish a message to a Redis channel.

    This is used to broadcast messages to other server instances.

    Args:
        channel: Redis channel name
        message: Message dictionary to publish

    Returns:
        True if published successfully
    """
    try:
        from app.events.publisher import get_redis_client

        client = await get_redis_client()

        message_json = json.dumps(message, default=str)
        await client.publish(channel, message_json)
        return True

    except Exception as e:
        logger.error(f"Failed to publish to Redis: {e}", exc_info=True)
        return False


class RedisPubSubManager:
    """
    Manager class for Redis pub/sub operations.

    Provides a clean interface for publishing and subscribing to
    Redis channels for cross-instance communication.
    """

    def __init__(self):
        self._running = False

    async def start(self) -> None:
        """Start the pub/sub listener."""
        if not self._running:
            await start_redis_listener()
            self._running = True

    async def stop(self) -> None:
        """Stop the pub/sub listener."""
        if self._running:
            await stop_redis_listener()
            self._running = False

    async def publish_event(
        self,
        booking_id: str,
        event_data: dict,
        target_rooms: list[str],
    ) -> bool:
        """
        Publish an event to Redis for distribution.

        Args:
            booking_id: The booking ID
            event_data: The event data dictionary
            target_rooms: Target WebSocket rooms

        Returns:
            True if published successfully
        """
        message = {
            "event": event_data,
            "target_rooms": target_rooms,
        }

        # Publish to booking-specific channel
        channel = f"events:booking:{booking_id}"
        return await publish_to_redis(channel, message)

    async def publish_to_room(
        self,
        room: str,
        message: dict,
    ) -> bool:
        """
        Publish a message to a specific room channel.

        Args:
            room: Room name
            message: Message to send

        Returns:
            True if published successfully
        """
        channel = f"room:{room}"
        return await publish_to_redis(
            channel, {"event": message, "target_rooms": [room]}
        )

    @property
    def is_running(self) -> bool:
        """Check if the listener is running."""
        return self._running


# Global instance
_pubsub_manager: Optional[RedisPubSubManager] = None


def get_pubsub_manager() -> RedisPubSubManager:
    """Get the global Redis pub/sub manager."""
    global _pubsub_manager
    if _pubsub_manager is None:
        _pubsub_manager = RedisPubSubManager()
    return _pubsub_manager
