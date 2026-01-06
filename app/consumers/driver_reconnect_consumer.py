"""
Driver reconnection SQS consumer with Redis coordination.

This consumer handles driver reconnection events in a multi-container setup,
ensuring only one container processes reconnection per driver using Redis
ownership locks.
"""

import asyncio
import json
import logging
from typing import Dict, Any, Optional
from uuid import UUID
import aioboto3
from botocore.exceptions import ClientError

from app.core.config import settings
from app.core.redis_state import get_state_manager, RedisStateManager
from app.websocket.manager import get_websocket_manager

logger = logging.getLogger(__name__)


class DriverReconnectConsumer:
    """
    Consumer for driver reconnection events.

    Implements Redis-based coordination to ensure only one container
    handles reconnection per driver.
    """

    def __init__(self, queue_url: str, dlq_url: Optional[str] = None):
        self.queue_url = queue_url
        self.dlq_url = dlq_url
        self.running = False
        self.session = aioboto3.Session()
        self.ws_manager = get_websocket_manager()
        self.state_manager: Optional[RedisStateManager] = (
            None  # Will be initialized in start()
        )
        self._sqs_client = None

    async def start(self):
        """Start consuming reconnection messages."""
        self.running = True
        self.state_manager = await get_state_manager()

        logger.info(
            f"🚀 Starting Driver Reconnect Consumer for queue: {self.queue_url}"
        )

        async with self.session.client(
            "sqs",
            region_name=settings.AWS_SNS_REGION,
        ) as sqs_client:
            self._sqs_client = sqs_client
            while self.running:
                try:
                    await self._poll_messages(sqs_client)
                except Exception as e:
                    logger.error(
                        f"Error in reconnect consumer loop: {e}", exc_info=True
                    )
                    await asyncio.sleep(5)

            logger.info("Driver Reconnect Consumer stopped")
            self._sqs_client = None

    async def stop(self):
        """Stop consuming messages."""
        logger.info("Stopping Driver Reconnect Consumer...")
        self.running = False

    async def _poll_messages(self, sqs_client):
        """Poll messages from SQS queue."""
        try:
            response = await sqs_client.receive_message(
                QueueUrl=self.queue_url,
                MaxNumberOfMessages=10,
                WaitTimeSeconds=2,
                VisibilityTimeout=60,  # Initial 60s - will extend during reconnect
                MessageAttributeNames=["All"],
                AttributeNames=["All"],
            )

            messages = response.get("Messages", [])
            if not messages:
                return

            logger.info(f"📨 Received {len(messages)} reconnection messages")

            # Process messages sequentially
            for msg in messages:
                await self._process_message(sqs_client, msg)

        except ClientError as e:
            logger.error(f"SQS receive error: {e}")
        except Exception as e:
            logger.error(f"Unexpected error polling: {e}", exc_info=True)

    async def _process_message(self, sqs_client, message: Dict[str, Any]):
        """
        Process a single reconnection message.

        Flow (Enhanced for multi-container coordination):
        1. Parse message
        2. Check idempotency key
           ❌ Exists → Delete message & exit
        3. Acquire Redis ownership lock
           ❌ Fail → Delete message & exit
        4. Update state → RECONNECTING
        5. Extend SQS visibility timeout (initial)
        6. Perform reconnect (with periodic visibility refresh)
        7. On success:
           - state → CONNECTED
           - reset retry_count
           - delete SQS message
        8. On failure:
           - increment retry_count
           - If retry_count > 3: state → UNREACHABLE, let message go to DLQ
           - Otherwise: let message retry
        9. Explicitly release Redis lock (REQUIRED)
        """
        receipt_handle = message["ReceiptHandle"]
        message_id = message["MessageId"]

        try:
            # Step 1: Parse message
            body = json.loads(message.get("Body", "{}"))

            # Handle SNS-wrapped messages
            if "Message" in body:
                event_data = json.loads(body["Message"])
            else:
                event_data = body.get("event_data", body)

            # Extract event_type from the correct location
            # SNS message structure: { "event_type": "...", "event_data": {...} }
            # Or nested: { "event_data": { "event_type": "...", ... } }
            event_type = (
                event_data.get(
                    "event_type"
                )  # From event_data (after unwrapping SNS Message)
                or body.get("event_type")  # From top-level body
            )

            # Only process driver.reconnect_required events
            if event_type != "driver.reconnect_required":
                # Not a reconnection event - skip (let RoleSQSConsumer handle it)
                logger.debug(
                    f"Skipping non-reconnection event: {event_type} (message {message_id})"
                )
                # Don't delete - let it be processed by RoleSQSConsumer
                return

            event_id = event_data.get("event_id")
            driver_id_str = event_data.get("driver_id")
            reason = event_data.get("reason", "unknown")

            if not driver_id_str:
                logger.error(f"Missing driver_id in message {message_id}")
                await sqs_client.delete_message(
                    QueueUrl=self.queue_url, ReceiptHandle=receipt_handle
                )
                return

            driver_id = UUID(driver_id_str)

            logger.info(
                f"🔄 Processing reconnection event {event_id} for driver {driver_id} "
                f"(reason: {reason})"
            )

            # Step 2: Check idempotency FIRST (before acquiring lock)
            if await self.state_manager.check_idempotency(event_id):
                logger.info(f"⏭️ Event {event_id} already processed, skipping")
                await sqs_client.delete_message(
                    QueueUrl=self.queue_url, ReceiptHandle=receipt_handle
                )
                return

            # Step 3: Try Redis SET NX ownership lock
            lock_acquired = await self.state_manager.acquire_ownership_lock(
                driver_id, ttl=60
            )

            if not lock_acquired:
                # Another container is handling this - delete message and exit
                logger.info(
                    f"⚠️ Ownership lock not acquired for driver {driver_id} - "
                    f"another container is handling reconnection"
                )
                await sqs_client.delete_message(
                    QueueUrl=self.queue_url, ReceiptHandle=receipt_handle
                )
                return

            try:
                # Step 4: Update state → RECONNECTING
                await self.state_manager.update_connection_state(
                    driver_id, "reconnecting", ttl=300
                )

                # Step 5: Extend SQS visibility timeout (initial - will refresh during reconnect)
                await sqs_client.change_message_visibility(
                    QueueUrl=self.queue_url,
                    ReceiptHandle=receipt_handle,
                    VisibilityTimeout=60,  # Initial 60 seconds
                )

                # Step 6: Perform reconnect logic (with periodic visibility refresh)
                reconnect_success = await self._perform_reconnect(
                    driver_id,
                    event_data,
                    receipt_handle,  # Pass for visibility refresh
                )

                # Step 7: Handle result
                if reconnect_success:
                    # Success: Update state, reset retry count, delete message
                    await self.state_manager.update_connection_state(
                        driver_id, "connected", ttl=300
                    )
                    await self.state_manager.reset_retry_count(driver_id)
                    await sqs_client.delete_message(
                        QueueUrl=self.queue_url, ReceiptHandle=receipt_handle
                    )
                    logger.info(f"✅ Reconnection successful for driver {driver_id}")
                else:
                    # Failure: Increment retry count and check limit
                    retry_count = await self.state_manager.increment_retry_count(
                        driver_id
                    )

                    if retry_count > 3:
                        # Too many retries - mark as unreachable and let go to DLQ
                        await self.state_manager.update_connection_state(
                            driver_id, "unreachable", ttl=3600
                        )
                        logger.error(
                            f"🚨 Driver {driver_id} marked as UNREACHABLE after {retry_count} retries"
                        )
                        # Don't delete - let it go to DLQ
                    else:
                        # Still within retry limit - update state and let message retry
                        await self.state_manager.update_connection_state(
                            driver_id, "disconnected", ttl=300
                        )
                        logger.warning(
                            f"❌ Reconnection failed for driver {driver_id} (retry {retry_count}/3)"
                        )
                        # Don't delete message - let it retry
                    return  # Exit without deleting message

            finally:
                # Step 8: Explicitly release Redis lock (REQUIRED - not optional)
                # This allows other containers to process new reconnection events immediately
                await self.state_manager.release_ownership_lock(driver_id)

        except Exception as e:
            logger.error(
                f"Error processing reconnection message {message_id}: {e}",
                exc_info=True,
            )
            # Don't delete on error - let it retry

    async def _perform_reconnect(
        self, driver_id: UUID, event_data: Dict[str, Any], receipt_handle: str
    ) -> bool:
        """
        Perform actual reconnection logic with periodic visibility timeout refresh.

        Args:
            driver_id: Driver UUID
            event_data: Event data from SNS message
            receipt_handle: SQS receipt handle for visibility timeout refresh

        Returns:
            True if reconnection successful, False otherwise
        """
        try:
            # Check if driver already has active connection
            driver_room = f"driver:{driver_id}"
            has_connection = self.ws_manager.has_connections(driver_room)

            if has_connection:
                logger.info(
                    f"Driver {driver_id} already has active WebSocket connection"
                )
                return True

            # Start reconnection attempt with visibility timeout refresh
            reconnect_task = asyncio.create_task(
                self._attempt_reconnect(driver_id, event_data)
            )
            refresh_task = asyncio.create_task(
                self._refresh_visibility_periodically(receipt_handle, max_duration=120)
            )

            try:
                # Wait for reconnect to complete (or timeout)
                reconnect_success = await asyncio.wait_for(reconnect_task, timeout=120)
                return reconnect_success
            except asyncio.TimeoutError:
                logger.warning(f"Reconnection timeout for driver {driver_id}")
                reconnect_task.cancel()
                return False
            finally:
                refresh_task.cancel()  # Stop visibility refresh

        except Exception as e:
            logger.error(f"Error in reconnect logic: {e}", exc_info=True)
            return False

        # Explicit return for type checker (should never reach here)
        return False

    async def _attempt_reconnect(
        self, driver_id: UUID, event_data: Dict[str, Any]
    ) -> bool:
        """
        Attempt actual reconnection logic.

        TODO: Implement actual reconnection mechanism:
        - Send push notification to driver app
        - Call external API to trigger reconnection
        - Wait for driver to reconnect naturally
        - Trigger WebSocket reconnection attempt

        Args:
            driver_id: Driver UUID
            event_data: Event data from SNS message

        Returns:
            True if reconnection successful, False otherwise
        """
        logger.info(f"Driver {driver_id} needs reconnection - implementing logic...")

        # TODO: Implement actual reconnection mechanism
        # For now, simulate a reconnection attempt
        await asyncio.sleep(2)  # Simulate reconnection delay

        # Check again if connection exists
        driver_room = f"driver:{driver_id}"
        has_connection = self.ws_manager.has_connections(driver_room)

        return has_connection

    async def _refresh_visibility_periodically(
        self, receipt_handle: str, max_duration: int = 120, refresh_interval: int = 20
    ) -> None:
        """
        Periodically refresh SQS message visibility timeout during long operations.

        Args:
            receipt_handle: SQS receipt handle
            max_duration: Maximum duration to refresh (seconds)
            refresh_interval: How often to refresh (seconds)
        """
        elapsed = 0
        while elapsed < max_duration:
            await asyncio.sleep(refresh_interval)
            elapsed += refresh_interval

            try:
                await self._refresh_visibility_timeout(receipt_handle, timeout=60)
                logger.debug(f"Refreshed visibility timeout (elapsed: {elapsed}s)")
            except Exception as e:
                logger.warning(f"Failed to refresh visibility timeout: {e}")
                break

    async def _refresh_visibility_timeout(self, receipt_handle: str, timeout: int = 60):
        """Refresh SQS message visibility timeout during long operations."""
        try:
            await self._sqs_client.change_message_visibility(
                QueueUrl=self.queue_url,
                ReceiptHandle=receipt_handle,
                VisibilityTimeout=timeout,
            )
        except Exception as e:
            logger.warning(f"Failed to refresh visibility timeout: {e}")


# Global consumer instance
_reconnect_consumer: Optional[DriverReconnectConsumer] = None


async def start_driver_reconnect_consumer() -> None:
    """Start the driver reconnection consumer."""
    global _reconnect_consumer

    if _reconnect_consumer and _reconnect_consumer.running:
        logger.warning("Driver reconnect consumer already running")
        return

    queue_url = settings.SQS_DRIVER_EVENTS_QUEUE_URL
    dlq_url = settings.SQS_DRIVER_EVENTS_DLQ_URL

    if not queue_url:
        logger.warning(
            "SQS_DRIVER_EVENTS_QUEUE_URL not configured, skipping reconnect consumer"
        )
        return

    _reconnect_consumer = DriverReconnectConsumer(queue_url, dlq_url)
    asyncio.create_task(_reconnect_consumer.start())
    logger.info("Driver reconnect consumer started")


async def stop_driver_reconnect_consumer() -> None:
    """Stop the driver reconnection consumer."""
    global _reconnect_consumer
    if _reconnect_consumer:
        await _reconnect_consumer.stop()
        _reconnect_consumer = None
