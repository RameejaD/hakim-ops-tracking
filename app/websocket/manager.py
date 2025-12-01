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

logger = logging.getLogger(__name__)


@dataclass
class ConnectionInfo:
    """Information about a WebSocket connection."""

    websocket: WebSocket
    user_id: UUID
    user_role: str  # customer, driver, technician, admin
    connected_at: datetime = field(default_factory=datetime.utcnow)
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

            # Remove connection
            del self._connections[connection_id]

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

        logger.debug(f"Connection {connection_id} joined room {room}")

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
        exclude_connections = exclude_connections or set()

        # Collect all unique connection IDs across rooms
        all_connection_ids: set[str] = set()
        for room in rooms:
            all_connection_ids.update(self._rooms.get(room, set()))

        # Remove excluded connections
        all_connection_ids -= exclude_connections

        sent_count = 0
        failed_connections = []

        for connection_id in all_connection_ids:
            if await self.send_to_connection(connection_id, message):
                sent_count += 1
            else:
                failed_connections.append(connection_id)

        # Clean up failed connections
        for conn_id in failed_connections:
            asyncio.create_task(self.disconnect(conn_id))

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

    def get_stats(self) -> dict:
        """Get manager statistics."""
        return {
            "total_connections": self.connection_count,
            "total_rooms": self.room_count,
            "unique_users": len(self._user_connections),
            "rooms": {
                room: len(connections) for room, connections in self._rooms.items()
            },
        }


# Global manager instance
_manager: Optional[WebSocketManager] = None


def get_websocket_manager() -> WebSocketManager:
    """Get the global WebSocket manager instance."""
    global _manager
    if _manager is None:
        _manager = WebSocketManager()
    return _manager
