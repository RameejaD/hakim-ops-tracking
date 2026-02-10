"""
WebSocket connection manager with room-based subscriptions.
Supports per-booking rooms and admin dashboard rooms.
"""

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional, Callable, Awaitable
from uuid import UUID

from fastapi import WebSocket
from starlette.websockets import WebSocketState
import redis.asyncio as redis

logger = logging.getLogger(__name__)


@dataclass
class ConnectionInfo:
    """Information about a WebSocket connection."""

    websocket: WebSocket
    user_id: UUID
    user_role: str  # customer, driver, technician, admin
    connected_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    rooms: set[str] = field(default_factory=set)
    metadata: dict = field(default_factory=dict)

    @property
    def connection_id(self) -> str:
        """Unique connection identifier."""
        return f"{self.user_id}:{id(self.websocket)}"


class WebSocketManager:
    """
    Manages WebSocket connections with room-based subscriptions.

    Room naming convention:
    - booking:{booking_id}:customer - Customer for specific booking
    - booking:{booking_id}:driver - Driver/technician for specific booking
    - booking:{booking_id}:all - All parties for specific booking
    - admin:dashboard:bookings - Admin booking dashboard
    - admin:dashboard:approvals - Admin approvals dashboard
    - admin:dashboard:drivers - Admin driver tracking dashboard
    """

    def __init__(self):
        # connection_id -> ConnectionInfo
        self._connections: dict[str, ConnectionInfo] = {}
        # room_name -> set of connection_ids
        self._rooms: dict[str, set[str]] = {}
        # user_id -> set of connection_ids (user can have multiple connections)
        self._user_connections: dict[str, set[str]] = {}
        # Lock for thread-safe operations
        self._lock = asyncio.Lock()
        # Message handlers by type
        self._handlers: dict[
            str, Callable[[ConnectionInfo, dict], Awaitable[None]]
        ] = {}
        # Event deduplication: connection_id -> set of sent event_ids
        self._sent_events: dict[str, set[str]] = {}
        # Redis client for global deduplication (lazy loaded)
        self._redis_client: Optional[redis.Redis] = None

    async def connect(
        self,
        websocket: WebSocket,
        user_id: UUID,
        user_role: str,
        initial_rooms: Optional[list[str]] = None,
        metadata: Optional[dict] = None,
    ) -> ConnectionInfo:
        """
        Accept a WebSocket connection and register it.

        Args:
            websocket: The WebSocket connection
            user_id: User ID from JWT
            user_role: User role (customer, driver, admin, etc.)
            initial_rooms: Rooms to join immediately
            metadata: Additional connection metadata

        Returns:
            ConnectionInfo for the new connection
        """
        await websocket.accept()

        conn_info = ConnectionInfo(
            websocket=websocket,
            user_id=user_id,
            user_role=user_role,
            metadata=metadata or {},
        )
        connection_id = conn_info.connection_id

        async with self._lock:
            # Store connection
            self._connections[connection_id] = conn_info

            # Track user's connections
            user_key = str(user_id)
            if user_key not in self._user_connections:
                self._user_connections[user_key] = set()
            self._user_connections[user_key].add(connection_id)

            # Join initial rooms
            if initial_rooms:
                for room in initial_rooms:
                    await self._join_room_internal(connection_id, room, conn_info)

        logger.info(
            f"WebSocket connected: user={user_id}, role={user_role}, rooms={initial_rooms}"
        )

        # Send welcome message
        await self.send_to_connection(
            connection_id,
            {
                "type": "connected",
                "connection_id": connection_id,
                "rooms": list(conn_info.rooms),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            },
        )

        # Trigger immediate SQS poll for fast reconnection delivery
        # This ensures events queued while user was offline are delivered immediately
        # Bypasses VisibilityTimeout cycle for instant delivery
        try:
            from app.consumers.role_sqs_consumer import trigger_immediate_poll_for_role

            # Map JWT role to SQS consumer role
            # JWT roles: customer, driver, admin, service_center_admin, company_admin
            # Consumer roles: customer, driver, admin, service_center, company
            role_mapping = {
                "service_center_admin": "service_center",
                "company_admin": "company",
                # Other roles map directly
                "customer": "customer",
                "driver": "driver",
                "admin": "admin",
            }
            consumer_role = role_mapping.get(user_role, user_role)

            # Trigger in background to not block connection
            asyncio.create_task(trigger_immediate_poll_for_role(consumer_role))
            logger.info(
                f"⚡ Triggered immediate SQS poll for consumer_role={consumer_role} (user_role={user_role}, user_id={user_id}) to deliver pending events"
            )
        except Exception as e:
            logger.warning(
                f"Failed to trigger immediate SQS poll for role={user_role}: {e}",
                exc_info=True,
            )

        return conn_info

    async def disconnect(self, connection_id: str) -> None:
        """
        Disconnect and clean up a WebSocket connection.
        """
        async with self._lock:
            conn_info = self._connections.get(connection_id)
            if not conn_info:
                return

            # Leave all rooms
            for room in list(conn_info.rooms):
                await self._leave_room_internal(connection_id, room, conn_info)

            # Remove from user connections
            user_key = str(conn_info.user_id)
            if user_key in self._user_connections:
                self._user_connections[user_key].discard(connection_id)
                if not self._user_connections[user_key]:
                    del self._user_connections[user_key]

            # Clean up sent events tracking for this connection
            if connection_id in self._sent_events:
                del self._sent_events[connection_id]

            # Remove connection
            del self._connections[connection_id]

            # NEW: If driver/technician disconnects, publish reconnection event
            if conn_info.user_role in (
                "driver",
                "technician",
                "emergency_technician",
                "tow_driver",
            ):
                try:
                    from app.events.driver_reconnect import (
                        publish_driver_reconnect_event,
                    )

                    # Publish in background to not block disconnect
                    asyncio.create_task(
                        publish_driver_reconnect_event(
                            driver_id=conn_info.user_id, reason="socket_disconnect"
                        )
                    )
                    logger.info(
                        f"Published driver reconnection event for driver {conn_info.user_id}"
                    )
                except Exception as e:
                    logger.warning(
                        f"Failed to publish driver reconnect event: {e}", exc_info=True
                    )

        logger.info(f"WebSocket disconnected: connection_id={connection_id}")

    async def join_room(self, connection_id: str, room: str) -> bool:
        """
        Add a connection to a room.

        Returns:
            True if successful, False if connection not found
        """
        async with self._lock:
            conn_info = self._connections.get(connection_id)
            if not conn_info:
                return False

            await self._join_room_internal(connection_id, room, conn_info)
            return True

    async def _join_room_internal(
        self,
        connection_id: str,
        room: str,
        conn_info: ConnectionInfo,
    ) -> None:
        """Internal method to join a room (must be called with lock held)."""
        if room not in self._rooms:
            self._rooms[room] = set()
        self._rooms[room].add(connection_id)
        conn_info.rooms.add(room)

        logger.info(
            f"🔗 Connection {connection_id} joined room '{room}' - Total rooms now: {len(self._rooms)}, Total connections in this room: {len(self._rooms[room])}, manager_id={id(self)}"
        )

    async def leave_room(self, connection_id: str, room: str) -> bool:
        """
        Remove a connection from a room.

        Returns:
            True if successful, False if connection not found
        """
        async with self._lock:
            conn_info = self._connections.get(connection_id)
            if not conn_info:
                return False

            await self._leave_room_internal(connection_id, room, conn_info)
            return True

    async def _leave_room_internal(
        self,
        connection_id: str,
        room: str,
        conn_info: ConnectionInfo,
    ) -> None:
        """Internal method to leave a room (must be called with lock held)."""
        if room in self._rooms:
            self._rooms[room].discard(connection_id)
            if not self._rooms[room]:
                del self._rooms[room]
        conn_info.rooms.discard(room)

        logger.debug(f"Connection {connection_id} left room {room}")

    async def send_to_connection(self, connection_id: str, message: dict) -> bool:
        """
        Send a message to a specific connection.

        Returns:
            True if sent successfully, False otherwise
        """
        conn_info = self._connections.get(connection_id)
        if not conn_info:
            return False

        try:
            if conn_info.websocket.client_state == WebSocketState.CONNECTED:
                await conn_info.websocket.send_json(message)
                return True
        except Exception as e:
            logger.warning(f"Failed to send to connection {connection_id}: {e}")
            # Connection might be dead, schedule cleanup
            asyncio.create_task(self.disconnect(connection_id))

        return False

    async def send_to_room(
        self,
        room: str,
        message: dict,
        exclude_connections: Optional[set[str]] = None,
    ) -> int:
        """
        Broadcast a message to all connections in a room.

        Args:
            room: Room name to broadcast to
            message: Message to send
            exclude_connections: Connection IDs to exclude from broadcast

        Returns:
            Number of connections message was sent to
        """
        exclude_connections = exclude_connections or set()
        connection_ids = self._rooms.get(room, set()).copy()

        sent_count = 0
        failed_connections = []

        for connection_id in connection_ids:
            if connection_id in exclude_connections:
                continue

            if await self.send_to_connection(connection_id, message):
                sent_count += 1
            else:
                failed_connections.append(connection_id)

        # Clean up failed connections
        for conn_id in failed_connections:
            asyncio.create_task(self.disconnect(conn_id))

        logger.debug(
            f"Broadcast to room {room}: sent={sent_count}, failed={len(failed_connections)}"
        )
        return sent_count

    async def send_to_rooms(
        self,
        rooms: list[str],
        message: dict,
        exclude_connections: Optional[set[str]] = None,
    ) -> int:
        """
        Broadcast a message to multiple rooms (de-duplicates connections).

        Returns:
            Number of unique connections message was sent to
        """
        import time

        start_time = time.perf_counter()

        exclude_connections = exclude_connections or set()

        # Collect all unique connection IDs across rooms
        collect_start = time.perf_counter()
        all_connection_ids: set[str] = set()
        for room in rooms:
            all_connection_ids.update(self._rooms.get(room, set()))

        # Remove excluded connections
        all_connection_ids -= exclude_connections
        collect_time = (time.perf_counter() - collect_start) * 1000

        sent_count = 0
        failed_connections = []

        send_start = time.perf_counter()
        for connection_id in all_connection_ids:
            if await self.send_to_connection(connection_id, message):
                sent_count += 1
            else:
                failed_connections.append(connection_id)
        send_time = (time.perf_counter() - send_start) * 1000

        # Clean up failed connections
        cleanup_start = time.perf_counter()
        for conn_id in failed_connections:
            asyncio.create_task(self.disconnect(conn_id))
        cleanup_time = (time.perf_counter() - cleanup_start) * 1000

        total_time = (time.perf_counter() - start_time) * 1000

        logger.debug(
            f"send_to_rooms timing: collect={collect_time:.2f}ms, "
            f"send={send_time:.2f}ms, cleanup={cleanup_time:.2f}ms, "
            f"total={total_time:.2f}ms | "
            f"rooms={len(rooms)}, connections={len(all_connection_ids)}, "
            f"sent={sent_count}, failed={len(failed_connections)}"
        )

        return sent_count

    async def send_to_user(self, user_id: UUID, message: dict) -> int:
        """
        Send a message to all connections of a specific user.

        Returns:
            Number of connections message was sent to
        """
        user_key = str(user_id)
        connection_ids = self._user_connections.get(user_key, set()).copy()

        sent_count = 0
        for connection_id in connection_ids:
            if await self.send_to_connection(connection_id, message):
                sent_count += 1

        return sent_count

    async def broadcast(
        self,
        message: dict,
        exclude_connections: Optional[set[str]] = None,
    ) -> int:
        """
        Broadcast a message to all connected clients.

        Returns:
            Number of connections message was sent to
        """
        exclude_connections = exclude_connections or set()
        connection_ids = set(self._connections.keys()) - exclude_connections

        sent_count = 0
        for connection_id in connection_ids:
            if await self.send_to_connection(connection_id, message):
                sent_count += 1

        return sent_count

    def register_handler(
        self,
        message_type: str,
        handler: Callable[[ConnectionInfo, dict], Awaitable[None]],
    ) -> None:
        """Register a handler for a specific message type."""
        self._handlers[message_type] = handler

    async def handle_message(self, connection_id: str, message: dict) -> None:
        """
        Handle an incoming message from a client.

        Message format:
        {
            "type": "message_type",
            "data": { ... }
        }
        """
        conn_info = self._connections.get(connection_id)
        if not conn_info:
            return

        message_type = message.get("type")
        if not message_type:
            await self.send_to_connection(
                connection_id,
                {
                    "type": "error",
                    "error": "Message type is required",
                },
            )
            return

        # Built-in message types
        if message_type == "ping":
            await self.send_to_connection(
                connection_id,
                {
                    "type": "pong",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                },
            )
            return

        if message_type == "join_room":
            room = message.get("data", {}).get("room")
            if room:
                await self.join_room(connection_id, room)
                await self.send_to_connection(
                    connection_id,
                    {
                        "type": "room_joined",
                        "room": room,
                    },
                )
            return

        if message_type == "leave_room":
            room = message.get("data", {}).get("room")
            if room:
                await self.leave_room(connection_id, room)
                await self.send_to_connection(
                    connection_id,
                    {
                        "type": "room_left",
                        "room": room,
                    },
                )
            return

        # Custom handlers
        handler = self._handlers.get(message_type)
        if handler:
            try:
                await handler(conn_info, message.get("data", {}))
            except Exception as e:
                logger.error(f"Handler error for {message_type}: {e}", exc_info=True)
                await self.send_to_connection(
                    connection_id,
                    {
                        "type": "error",
                        "error": f"Handler error: {str(e)}",
                    },
                )
        else:
            await self.send_to_connection(
                connection_id,
                {
                    "type": "error",
                    "error": f"Unknown message type: {message_type}",
                },
            )

    def get_room_connections(self, room: str) -> list[ConnectionInfo]:
        """Get all connections in a room."""
        connection_ids = self._rooms.get(room, set())
        return [
            self._connections[cid] for cid in connection_ids if cid in self._connections
        ]

    def get_user_connections(self, user_id: UUID) -> list[ConnectionInfo]:
        """Get all connections for a user."""
        user_key = str(user_id)
        connection_ids = self._user_connections.get(user_key, set())
        return [
            self._connections[cid] for cid in connection_ids if cid in self._connections
        ]

    @property
    def connection_count(self) -> int:
        """Total number of active connections."""
        return len(self._connections)

    @property
    def room_count(self) -> int:
        """Total number of active rooms."""
        return len(self._rooms)

    async def _get_redis_client(self):
        """Get or create Redis client for global deduplication."""
        if self._redis_client is None:
            try:
                from app.events.publisher import get_redis_client

                self._redis_client = await get_redis_client()
            except Exception as e:
                logger.warning(
                    f"Failed to initialize Redis client for deduplication: {e}"
                )
        return self._redis_client

    async def _is_event_already_sent_to_room(self, event_id: str, room: str) -> bool:
        """
        Check if an event has already been sent to a specific room (across all instances).
        Uses Redis with TTL for cross-instance deduplication.

        Args:
            event_id: Unique event identifier
            room: Room name

        Returns:
            True if event was already sent to this room, False otherwise
        """
        import time

        start_time = time.perf_counter()

        try:
            redis_get_start = time.perf_counter()
            redis_client = await self._get_redis_client()
            redis_get_time = (time.perf_counter() - redis_get_start) * 1000

            if redis_client is None:
                # If Redis is unavailable, skip dedup (fail open)
                return False

            redis_key = f"event:sent:{event_id}:{room}"

            # Check if key exists
            exists_start = time.perf_counter()
            exists = await redis_client.exists(redis_key)
            exists_time = (time.perf_counter() - exists_start) * 1000

            total_time = (time.perf_counter() - start_time) * 1000

            if exists:
                logger.debug(
                    f"Event {event_id} already sent to room {room} (found in Redis) | "
                    f"Redis get: {redis_get_time:.2f}ms, Exists check: {exists_time:.2f}ms, "
                    f"Total: {total_time:.2f}ms"
                )
                return True

            logger.debug(
                f"Event {event_id} dedup check for room {room}: NOT sent yet | "
                f"Redis get: {redis_get_time:.2f}ms, Exists check: {exists_time:.2f}ms, "
                f"Total: {total_time:.2f}ms"
            )

            # Don't mark as sent yet - only mark after successful delivery
            return False

        except Exception as e:
            logger.warning(
                f"Redis deduplication check failed for event {event_id} in room {room}: {e}"
            )
            # Fail open - allow event if Redis check fails
            return False

    def _is_event_already_sent_to_connection(
        self, connection_id: str, event_id: str
    ) -> bool:
        """
        Check if an event has already been sent to a specific connection.

        Args:
            connection_id: Connection identifier
            event_id: Event identifier

        Returns:
            True if event was already sent to this connection
        """
        if connection_id not in self._sent_events:
            self._sent_events[connection_id] = set()

        if event_id in self._sent_events[connection_id]:
            logger.debug(f"Event {event_id} already sent to connection {connection_id}")
            return True

        # Mark as sent to this connection
        self._sent_events[connection_id].add(event_id)

        # FIX #1: Limit set size to prevent memory leaks (keep last 500 events per connection)
        # Reduced from 1000 to 500 and cleanup more aggressively
        if len(self._sent_events[connection_id]) > 500:
            # Remove oldest 250 events (50% cleanup)
            events_list = list(self._sent_events[connection_id])
            self._sent_events[connection_id] = set(events_list[250:])
            logger.debug(
                f"Cleaned up event deduplication cache for connection {connection_id}: "
                f"kept last 250 events"
            )

        return False

    async def send_event_with_deduplication(
        self,
        room: str,
        event: dict,
        exclude_connections: Optional[set[str]] = None,
    ) -> int:
        """
        Send an event to a room with deduplication (both connection-level and global).

        Args:
            room: Room name to broadcast to
            event: Event dictionary (must have event_id in metadata or root)
            exclude_connections: Connection IDs to exclude

        Returns:
            Number of connections message was sent to
        """
        # Extract event_id
        event_id = None
        if "event" in event and isinstance(event["event"], dict):
            event_id = event["event"].get("event_id")
        elif "event_id" in event:
            event_id = event["event_id"]

        if not event_id:
            # No event_id, fall back to regular send
            logger.warning("Event missing event_id, skipping deduplication")
            return await self.send_to_room(room, event, exclude_connections)

        event_id_str = str(event_id)

        logger.info(
            f"🔍 Checking event deduplication: event_id={event_id_str}, room={room}, manager_id={id(self)}"
        )

        # Per-room deduplication check (Redis)
        if await self._is_event_already_sent_to_room(event_id_str, room):
            logger.info(
                f"⚠️ Skipping duplicate event {event_id_str} (already sent to room {room})"
            )
            return 0

        # Send to connections in room with connection-level deduplication
        exclude_connections = exclude_connections or set()
        connection_ids = self._rooms.get(room, set()).copy()

        logger.info(
            f"🔍 send_event_with_deduplication: room={room}, event_id={event_id_str}, connections_in_room={len(connection_ids)}, all_rooms={list(self._rooms.keys())}"
        )

        sent_count = 0
        failed_connections = []

        for connection_id in connection_ids:
            if connection_id in exclude_connections:
                continue

            # Connection-level deduplication check
            if self._is_event_already_sent_to_connection(connection_id, event_id_str):
                continue

            if await self.send_to_connection(connection_id, event):
                sent_count += 1
            else:
                failed_connections.append(connection_id)

        # Clean up failed connections
        for conn_id in failed_connections:
            asyncio.create_task(self.disconnect(conn_id))

        logger.debug(
            f"Broadcast event {event_id_str} to room {room}: sent={sent_count}, failed={len(failed_connections)}"
        )

        # Mark as sent to this room only if successfully delivered to at least one connection
        if sent_count > 0:
            try:
                redis_client = await self._get_redis_client()
                if redis_client:
                    redis_key = f"event:sent:{event_id_str}:{room}"
                    await redis_client.setex(redis_key, 3600, "1")
                    logger.debug(f"Marked event {event_id_str} as sent to room {room}")
            except Exception as e:
                logger.warning(f"Failed to mark event as sent to room {room}: {e}")

        return sent_count

    def has_connections(self, room: str) -> bool:
        """
        Check if a room currently has any active connections.

        Args:
            room: Room name
        Returns:
            True if at least one connection is in the room, otherwise False.
        """
        return bool(self._rooms.get(room))

    async def send_event_to_rooms_with_deduplication(
        self,
        rooms: list[str],
        event: dict,
        exclude_connections: Optional[set[str]] = None,
    ) -> int:
        """
        Send an event to multiple rooms with deduplication.

        Args:
            rooms: List of room names
            event: Event dictionary (must have event_id)
            exclude_connections: Connection IDs to exclude

        Returns:
            Number of unique connections message was sent to
        """
        # Extract event_id
        event_id = None
        if "event" in event and isinstance(event["event"], dict):
            event_id = event["event"].get("event_id")
        elif "event_id" in event:
            event_id = event["event_id"]

        if not event_id:
            # No event_id, fall back to regular send
            logger.warning("Event missing event_id, skipping deduplication")
            return await self.send_to_rooms(rooms, event, exclude_connections)

        event_id_str = str(event_id)

        # Collect all unique connection IDs across rooms (no global dedup needed - handled per-connection)
        exclude_connections = exclude_connections or set()
        all_connection_ids: set[str] = set()
        for room in rooms:
            all_connection_ids.update(self._rooms.get(room, set()))

        # Remove excluded connections
        all_connection_ids -= exclude_connections

        sent_count = 0
        failed_connections = []

        for connection_id in all_connection_ids:
            # Connection-level deduplication check
            if self._is_event_already_sent_to_connection(connection_id, event_id_str):
                continue

            if await self.send_to_connection(connection_id, event):
                sent_count += 1
            else:
                failed_connections.append(connection_id)

        # Clean up failed connections
        for conn_id in failed_connections:
            asyncio.create_task(self.disconnect(conn_id))

        logger.debug(
            f"Broadcast event {event_id_str} to {len(rooms)} rooms: sent={sent_count}, failed={len(failed_connections)}"
        )
        return sent_count

    def get_stats(self) -> dict:
        """Get manager statistics."""
        return {
            "total_connections": self.connection_count,
            "total_rooms": self.room_count,
            "unique_users": len(self._user_connections),
            "rooms": {
                room: len(connections) for room, connections in self._rooms.items()
            },
            "sent_events_tracked": sum(
                len(events) for events in self._sent_events.values()
            ),
        }


# Global manager instance
_manager: Optional[WebSocketManager] = None


def get_websocket_manager() -> WebSocketManager:
    """Get the global WebSocket manager instance."""
    global _manager
    if _manager is None:
        _manager = WebSocketManager()
        logger.info(f"🆕 Created NEW WebSocket manager instance: id={id(_manager)}")
    else:
        logger.debug(f"♻️ Returning existing WebSocket manager: id={id(_manager)}")
    return _manager
