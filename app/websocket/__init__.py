"""
WebSocket module for real-time communication.
"""

from app.websocket.manager import (
    WebSocketManager,
    get_websocket_manager,
    ConnectionInfo,
)
from app.websocket.routes import router as websocket_router
from app.websocket.redis_pubsub import (
    RedisPubSubManager,
    get_pubsub_manager,
    start_redis_listener,
    stop_redis_listener,
)

__all__ = [
    "WebSocketManager",
    "get_websocket_manager",
    "ConnectionInfo",
    "websocket_router",
    "RedisPubSubManager",
    "get_pubsub_manager",
    "start_redis_listener",
    "stop_redis_listener",
]
