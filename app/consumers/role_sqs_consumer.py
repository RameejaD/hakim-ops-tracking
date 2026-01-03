"""
Role-based SQS consumers for guaranteed event delivery.

This module implements role-specific SQS consumers that:
- Poll from role-based SQS queues (customer, driver, admin)
- Attempt WebSocket delivery for online users
- Track delivery status in event_log table
- Automatically delete messages after processing
"""

import asyncio
import json
import logging
from typing import Dict, Any, List, Optional
from uuid import UUID
import aioboto3
from botocore.exceptions import ClientError
from sqlalchemy import update

from app.core.config import settings
from app.core.database import AsyncSessionLocal
from app.models.event_log import EventLog
from app.websocket.manager import get_websocket_manager

logger = logging.getLogger(__name__)

# Global consumer instances
_consumers: Dict[str, "RoleSQSConsumer"] = {}
_consumer_tasks: List[asyncio.Task] = []


class RoleSQSConsumer:
    """
    Role-based SQS consumer for guaranteed event delivery.

    Polls messages from role-specific SQS queues and attempts WebSocket delivery.
    If user is offline, the message remains in event_log for later sync.
    """

    def __init__(self, role: str, queue_url: str, dlq_url: Optional[str] = None):
        """
        Initialize role-based consumer.

        Args:
            role: User role (customer, driver, admin)
            queue_url: SQS queue URL for this role
            dlq_url: Dead letter queue URL (optional)
        """
        self.role = role
        self.queue_url = queue_url
        self.dlq_url = dlq_url
        self.running = False
        self.session = aioboto3.Session()
        self.ws_manager = get_websocket_manager()
        logger.info(f"Initialized {role} SQS consumer for queue: {queue_url}")

    async def start(self):
        """Start consuming messages from the queue."""
        self.running = True
        logger.info(f"[{self.role.upper()}] Starting SQS consumer...")

        async with self.session.client(
            "sqs",
            region_name=settings.AWS_SNS_REGION,
        ) as sqs_client:
            while self.running:
                try:
                    await self._poll_messages(sqs_client)
                except Exception as e:
                    logger.error(
                        f"[{self.role.upper()}] Error in consumer loop: {e}",
                        exc_info=True,
                    )
                    await asyncio.sleep(5)  # Back off on errors

    async def stop(self):
        """Stop consuming messages."""
        logger.info(f"[{self.role.upper()}] Stopping SQS consumer...")
        self.running = False

    async def _poll_messages(self, sqs_client):
        """
        Poll messages from SQS queue with long polling.

        Args:
            sqs_client: Async SQS client
        """
        try:
            response = await sqs_client.receive_message(
                QueueUrl=self.queue_url,
                MaxNumberOfMessages=10,  # Process up to 10 messages at a time
                WaitTimeSeconds=2,  # Short polling for faster reconnection delivery
                VisibilityTimeout=2,  # Fast retry if no connections (vs 30s default)
                MessageAttributeNames=["All"],
                AttributeNames=["All"],
            )

            messages = response.get("Messages", [])

            if not messages:
                return  # No messages, long poll will retry

            logger.info(
                f"[{self.role.upper()}] Received {len(messages)} messages from queue"
            )

            # Sort messages by timestamp to maintain event order
            sorted_messages = await self._sort_messages_by_timestamp(messages)

            # Process messages sequentially to maintain order
            for msg in sorted_messages:
                await self._process_message(sqs_client, msg)

        except ClientError as e:
            logger.error(f"[{self.role.upper()}] SQS receive error: {e}")
        except Exception as e:
            logger.error(
                f"[{self.role.upper()}] Unexpected error polling: {e}",
                exc_info=True,
            )

    async def _sort_messages_by_timestamp(
        self, messages: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """
        Sort messages by event timestamp to maintain chronological order.

        Args:
            messages: List of SQS messages

        Returns:
            Sorted list of messages (oldest first)
        """
        messages_with_timestamps = []

        for msg in messages:
            try:
                # Parse SNS wrapper
                body = json.loads(msg["Body"])
                if "Message" in body:
                    event = json.loads(body["Message"])
                else:
                    event = body

                # Extract timestamp from nested event structure
                # Event structure: {"event_type": "...", "event_data": {"event": {"metadata": {"timestamp": "..."}}}}
                timestamp = None

                # Try multiple paths to find timestamp
                if "timestamp" in event:
                    timestamp = event["timestamp"]
                elif "event_data" in event and "event" in event["event_data"]:
                    timestamp = event["event_data"]["event"]["metadata"].get(
                        "timestamp"
                    )

                logger.debug(
                    f"[{self.role.upper()}] Extracted timestamp: {timestamp} for event {event.get('event_type')}"
                )

                if timestamp:
                    messages_with_timestamps.append((timestamp, msg))
                else:
                    # If no timestamp, use SQS message timestamp as fallback
                    logger.warning(
                        f"[{self.role.upper()}] No timestamp found, using SQS timestamp"
                    )
                    messages_with_timestamps.append(
                        (msg.get("Attributes", {}).get("SentTimestamp", "0"), msg)
                    )
            except Exception as e:
                logger.warning(
                    f"[{self.role.upper()}] Failed to extract timestamp from message: {e}"
                )
                # Add to end if parsing fails
                messages_with_timestamps.append(("9999-12-31T23:59:59Z", msg))

        # Sort by timestamp (oldest first)
        messages_with_timestamps.sort(key=lambda x: x[0])

        # Return sorted messages
        return [msg for _, msg in messages_with_timestamps]

    async def _process_message(self, sqs_client, message: Dict[str, Any]):
        """
        Process a single SQS message.

        Steps:
        1. Parse SNS wrapper to extract event
        2. Attempt WebSocket delivery
        3. Update delivery status in event_log
        4. Delete message from queue

        Args:
            sqs_client: Async SQS client
            message: SQS message
        """
        receipt_handle = message["ReceiptHandle"]
        message_id = message["MessageId"]

        try:
            # Parse message body (SNS wraps messages)
            body = json.loads(message["Body"])

            # Extract actual event from SNS wrapper
            if "Message" in body:
                event = json.loads(body["Message"])
            else:
                event = body

            event_type = event.get("event_type")
            event_data = event.get("event_data", {})
            target_rooms = event_data.get("target_rooms", [])

            # DEBUG: Log event structure to understand the issue
            logger.info(
                f"[{self.role.upper()}] DEBUG - Event keys: {list(event.keys())}"
            )
            if "event_data" in event:
                logger.info(
                    f"[{self.role.upper()}] DEBUG - event_data keys: {list(event_data.keys())}"
                )
                logger.info(
                    f"[{self.role.upper()}] DEBUG - target_rooms: {target_rooms}"
                )

            # Filter to only rooms for this consumer's role
            # Room formats: "booking:xxx:customer", "admin:dashboard:xxx", "driver:xxx", "customer:xxx", "service_center:xxx", "company:xxx"
            role_specific_rooms = []
            for room in target_rooms:
                if self.role == "admin" and room.startswith("admin:"):
                    role_specific_rooms.append(room)
                elif self.role in ("customer", "driver", "service_center", "company"):
                    # Match both patterns: "booking:xxx:role" and "role:xxx"
                    if f":{self.role}" in room or room.startswith(f"{self.role}:"):
                        role_specific_rooms.append(room)

            logger.info(
                f"[{self.role.upper()}] DEBUG - Processing event: {event_type} "
                f"for rooms: {role_specific_rooms} (filtered from {len(target_rooms)} total)"
            )

            # Attempt WebSocket delivery
            logger.info(
                f"[{self.role.upper()}] DEBUG - Attempting WebSocket delivery to rooms: {role_specific_rooms}"
            )
            ws_delivered = await self._try_websocket_delivery(
                event, role_specific_rooms
            )
            logger.info(
                f"[{self.role.upper()}] DEBUG - WebSocket delivery result: {ws_delivered}"
            )

            # Update delivery status in event_log
            await self._update_delivery_status(
                event_id=event.get("event_data", {})
                .get("event", {})
                .get("metadata", {})
                .get("event_id"),
                ws_delivered=ws_delivered,
                role=self.role,
            )

            # Only delete if successfully delivered to at least one WebSocket connection
            # If not delivered (no active connections), leave message in queue for retry
            # This ensures reconnecting users receive the event automatically
            if ws_delivered:
                await sqs_client.delete_message(
                    QueueUrl=self.queue_url, ReceiptHandle=receipt_handle
                )
                logger.debug(
                    f"[{self.role.upper()}] ✅ Delivered and deleted message {message_id}"
                )
            else:
                logger.info(
                    f"[{self.role.upper()}] ⚠️ No connections - keeping message {message_id} for retry (VisibilityTimeout={2}s)"
                )

        except json.JSONDecodeError as e:
            logger.error(
                f"[{self.role.upper()}] Failed to parse message {message_id}: {e}"
            )
            # Delete malformed messages (they won't fix themselves)
            await sqs_client.delete_message(
                QueueUrl=self.queue_url, ReceiptHandle=receipt_handle
            )

        except Exception as e:
            logger.error(
                f"[{self.role.upper()}] Error processing message {message_id}: {e}",
                exc_info=True,
            )
            # Don't delete - let it retry (will go to DLQ after max retries)

    async def _try_websocket_delivery(
        self, event: Dict[str, Any], target_rooms: List[str]
    ) -> bool:
        """
        Try to deliver event via WebSocket to target rooms.

        Args:
            event: Event payload
            target_rooms: List of WebSocket room names

        Returns:
            bool: True if delivered to at least one connection, False otherwise
        """
        if not target_rooms:
            return False

        delivered = False

        # Ensure event has event_id at top-level for deduplication
        # Check multiple possible paths for event_id
        event_id = (
            event.get("event_data", {})
            .get("event", {})
            .get("metadata", {})
            .get("event_id")  # From event persister (nested)
            or event.get("event_data", {}).get("event_id")  # From direct publish
            or event.get("event", {})
            .get("metadata", {})
            .get("event_id")  # Alternative path
            or event.get("event_id")  # Top-level
        )
        if event_id:
            event = {**event, "event_id": event_id}

        for room in target_rooms:
            try:
                logger.info(f"[{self.role.upper()}] DEBUG - Sending to room: {room}")
                sent_count = await self.ws_manager.send_event_with_deduplication(
                    room, event
                )
                if sent_count > 0:
                    delivered = True
                    logger.info(
                        f"[{self.role.upper()}] ✅ Delivered to room: {room} (sent={sent_count})"
                    )
                else:
                    logger.info(
                        f"[{self.role.upper()}] ⚠️ No active connections in room: {room}"
                    )
            except Exception as e:
                logger.error(
                    f"[{self.role.upper()}] ❌ Error delivering to room {room}: {e}"
                )

        return delivered

    async def _update_delivery_status(
        self,
        event_id: Optional[str],
        ws_delivered: bool,
        role: str,
    ):
        """
        Update delivery status in event_log table.

        Args:
            event_id: Event ID (UUID)
            ws_delivered: Whether event was delivered via WebSocket
            role: User role that received the event
        """
        if not event_id:
            return

        try:
            # pyrefly: ignore [bad-context-manager]
            async with AsyncSessionLocal() as db:
                # Update delivered_to_sqs list
                stmt = (
                    update(EventLog)
                    .where(EventLog.event_id == UUID(event_id))
                    .values(
                        delivered_to_sqs=EventLog.delivered_to_sqs + [f"{role}:sqs"]
                    )
                )
                await db.execute(stmt)
                await db.commit()

                logger.debug(
                    f"[{self.role.upper()}] Updated delivery status for event {event_id}"
                )

        except Exception as e:
            logger.error(
                f"[{self.role.upper()}] Failed to update delivery status: {e}",
                exc_info=True,
            )


# =====================================================================
# CONSUMER MANAGEMENT
# =====================================================================


async def start_role_consumers():
    """
    Start all role-based SQS consumers.

    Creates and starts consumers for customer, driver, and admin queues.
    """
    global _consumers, _consumer_tasks

    logger.info("Starting role-based SQS consumers...")

    # Define role-queue mappings
    role_queues = [
        {
            "role": "customer",
            "queue_url": settings.SQS_CUSTOMER_EVENTS_QUEUE_URL,
            "dlq_url": settings.SQS_CUSTOMER_EVENTS_DLQ_URL,
        },
        {
            "role": "driver",
            "queue_url": settings.SQS_DRIVER_EVENTS_QUEUE_URL,
            "dlq_url": settings.SQS_DRIVER_EVENTS_DLQ_URL,
        },
        {
            "role": "admin",
            "queue_url": settings.SQS_ADMIN_EVENTS_QUEUE_URL,
            "dlq_url": settings.SQS_ADMIN_EVENTS_DLQ_URL,
        },
        {
            "role": "service_center",
            "queue_url": settings.SQS_SERVICE_CENTER_EVENTS_QUEUE_URL,
            "dlq_url": settings.SQS_SERVICE_CENTER_EVENTS_DLQ_URL,
        },
        {
            "role": "company",
            "queue_url": settings.SQS_COMPANY_EVENTS_QUEUE_URL,
            "dlq_url": settings.SQS_COMPANY_EVENTS_DLQ_URL,
        },
    ]

    # Create and start consumers
    for config in role_queues:
        if not config["queue_url"]:
            logger.warning(f"Queue URL not configured for role: {config['role']}")
            continue

        consumer = RoleSQSConsumer(
            role=config["role"],
            queue_url=config["queue_url"],
            dlq_url=config.get("dlq_url"),
        )

        _consumers[config["role"]] = consumer

        # Start consumer in background task
        task = asyncio.create_task(consumer.start())
        _consumer_tasks.append(task)

    logger.info(f"Started {len(_consumers)} role-based SQS consumers")


async def stop_role_consumers():
    """
    Stop all role-based SQS consumers.

    Gracefully stops all running consumers and waits for tasks to complete.
    """
    global _consumers, _consumer_tasks

    logger.info("Stopping role-based SQS consumers...")

    # Stop all consumers
    for consumer in _consumers.values():
        await consumer.stop()

    # Wait for all tasks to complete (with timeout)
    if _consumer_tasks:
        try:
            await asyncio.wait_for(
                asyncio.gather(*_consumer_tasks, return_exceptions=True),
                timeout=30.0,
            )
        except asyncio.TimeoutError:
            logger.warning("Consumer tasks did not stop within timeout")

    _consumers.clear()
    _consumer_tasks.clear()

    logger.info("All role-based SQS consumers stopped")
