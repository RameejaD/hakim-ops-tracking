"""
Redis-based state management for connection tracking and coordination.

This module provides Redis-based coordination for multi-container setups,
ensuring only one container handles reconnection per driver.
"""

import json
import logging
from typing import Optional, Dict, Any
from datetime import datetime, timezone
from uuid import UUID
import redis.asyncio as redis

from app.core.config import settings
from app.core.container import CONTAINER_ID

logger = logging.getLogger(__name__)

# Initialize Redis client (following customers-partners pattern)
redis_client = redis.Redis(
    host=settings.HOST, port=settings.PORT, db=settings.DB, decode_responses=True
)


class RedisStateManager:
    """Manages connection state and ownership in Redis."""

    async def acquire_ownership_lock(self, driver_id: UUID, ttl: int = 60) -> bool:
        """
        Acquire ownership lock for driver reconnection.

        Args:
            driver_id: Driver UUID
            ttl: Lock TTL in seconds (default 60)

        Returns:
            True if lock acquired, False if already owned
        """
        key = f"driver:{driver_id}:owner"

        try:
            # SET with NX (only if not exists) and EX (expire)
            result = await redis_client.set(
                key,
                CONTAINER_ID,
                nx=True,  # Only set if not exists
                ex=ttl,  # Expire after TTL seconds
            )

            if result:
                logger.info(
                    f"✅ Acquired ownership lock for driver {driver_id} "
                    f"(container: {CONTAINER_ID})"
                )
                return True
            else:
                # Check who owns it
                owner = await redis_client.get(key)
                logger.warning(
                    f"⚠️ Ownership lock already held for driver {driver_id} "
                    f"by container: {owner}"
                )
                return False

        except Exception as e:
            logger.error(f"Failed to acquire ownership lock: {e}", exc_info=True)
            return False

    async def release_ownership_lock(self, driver_id: UUID) -> None:
        """
        Release ownership lock (REQUIRED - not optional).

        Must be called immediately after reconnect completes to allow
        other containers to process new reconnection events.
        TTL is only a safety fallback for crashed containers.
        """
        key = f"driver:{driver_id}:owner"

        try:
            # Only delete if we own it
            owner = await redis_client.get(key)
            if owner == CONTAINER_ID:
                await redis_client.delete(key)
                logger.info(f"✅ Released ownership lock for driver {driver_id}")
            else:
                logger.warning(
                    f"⚠️ Cannot release lock - owned by {owner}, not {CONTAINER_ID}"
                )
        except Exception as e:
            logger.warning(f"Failed to release ownership lock: {e}")

    async def get_connection_state(self, driver_id: UUID) -> Optional[Dict[str, Any]]:
        """
        Get current connection state for driver.

        Returns:
            {
                "status": "connected" | "disconnected" | "reconnecting",
                "updated_at": <timestamp>,
                "container_id": <container_id>
            } or None if not found
        """
        key = f"driver:{driver_id}:state"

        try:
            data = await redis_client.get(key)
            if data:
                return json.loads(data)
            return None
        except Exception as e:
            logger.error(f"Failed to get connection state: {e}")
            return None

    async def update_connection_state(
        self,
        driver_id: UUID,
        status: str,  # "connected" | "disconnected" | "reconnecting" | "unreachable"
        ttl: int = 300,  # 5 minutes default TTL
    ) -> bool:
        """
        Update connection state in Redis.

        Args:
            driver_id: Driver UUID
            status: Connection status
            ttl: TTL in seconds

        Returns:
            True if updated successfully
        """
        key = f"driver:{driver_id}:state"

        state = {
            "status": status,
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "container_id": CONTAINER_ID,
        }

        try:
            await redis_client.setex(key, ttl, json.dumps(state))
            logger.info(f"Updated connection state for driver {driver_id}: {status}")
            return True
        except Exception as e:
            logger.error(f"Failed to update connection state: {e}")
            return False

    async def check_idempotency(self, event_id: str, ttl: int = 300) -> bool:
        """
        Check if reconnection event was already processed.

        Args:
            event_id: Unique event identifier
            ttl: TTL in seconds (default 5 minutes)

        Returns:
            True if already processed (should skip), False if new
        """
        key = f"reconnect:event:{event_id}"

        try:
            # Try to set with NX - if it exists, return True (already processed)
            result = await redis_client.set(key, "1", nx=True, ex=ttl)
            return not result  # True if already exists (not set), False if new
        except Exception as e:
            logger.error(f"Failed to check idempotency: {e}")
            return False  # Fail open - process event if Redis fails

    async def mark_driver_unreachable(self, driver_id: UUID) -> None:
        """Mark driver as unreachable (when message reaches DLQ)."""
        await self.update_connection_state(
            driver_id,
            "unreachable",
            ttl=3600,  # 1 hour
        )
        logger.warning(f"Marked driver {driver_id} as UNREACHABLE (DLQ reached)")

    async def increment_retry_count(self, driver_id: UUID) -> int:
        """
        Increment retry counter for driver reconnection attempts.

        Args:
            driver_id: Driver UUID

        Returns:
            Current retry count after increment
        """
        key = f"driver:{driver_id}:retry_count"

        try:
            count = await redis_client.incr(key)
            if count == 1:
                # First increment - set TTL
                await redis_client.expire(key, 600)  # 10 minutes
            logger.info(f"Retry count for driver {driver_id}: {count}")
            return count
        except Exception as e:
            logger.error(f"Failed to increment retry count: {e}")
            return 0

    async def reset_retry_count(self, driver_id: UUID) -> None:
        """Reset retry counter after successful reconnect."""
        key = f"driver:{driver_id}:retry_count"

        try:
            await redis_client.delete(key)
            logger.info(f"Reset retry count for driver {driver_id}")
        except Exception as e:
            logger.warning(f"Failed to reset retry count: {e}")


# Global instance
_state_manager = RedisStateManager()


async def get_state_manager() -> RedisStateManager:
    """Get global Redis state manager instance."""
    return _state_manager
