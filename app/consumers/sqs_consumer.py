"""
SQS consumer for processing events and broadcasting via WebSocket.

⚠️ DEPRECATED: This consumer is no longer used. Use role-based consumers instead.
See: app/consumers/role_sqs_consumer.py

In production, events flow:
1. Services publish to SNS topics
2. SNS fans out to SQS queues
3. This consumer processes SQS messages
4. Messages are broadcast to WebSocket clients
5. Events are persisted to the event store
"""

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Optional, Any
from uuid import UUID

from app.core.config import settings
from app.core.database import AsyncSessionLocal
from app.models.events import BookingEvent
from app.websocket.manager import get_websocket_manager

logger = logging.getLogger(__name__)

# Global consumer instance
_consumer: Optional["SQSConsumer"] = None
_consumer_task: Optional[asyncio.Task] = None


class SQSConsumer:
    """
    AWS SQS consumer that processes events and broadcasts via WebSocket.

    Features:
    - Long polling for efficient message retrieval
    - Batch processing for throughput
    - Dead letter queue support for failed messages
    - Event persistence to database
    - WebSocket broadcast
    """

    def __init__(
        self,
        queue_url: str,
        dead_letter_queue_url: Optional[str] = None,
        max_messages: int = 10,
        wait_time_seconds: int = 20,
        visibility_timeout: int = 30,
    ):
        self.queue_url = queue_url
        self.dead_letter_queue_url = dead_letter_queue_url
        self.max_messages = max_messages
        self.wait_time_seconds = wait_time_seconds
        self.visibility_timeout = visibility_timeout
        self._sqs_client: Optional[Any] = None
        self._running = False
        self._processed_count = 0
        self._error_count = 0

    async def _get_sqs_client(self):
        """Lazy initialization of SQS client with IAM role-based authentication."""
        if self._sqs_client is None:
            try:
                import aioboto3

                session = aioboto3.Session()
                # Use IAM role-based auth - boto3 auto-discovers credentials from:
                # 1. Environment variables (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY)
                # 2. AWS credentials file (~/.aws/credentials)
                # 3. IAM instance role (for EC2/ECS)
                self._sqs_client = await session.client(
                    "sqs",
                    region_name=settings.AWS_REGION,
                ).__aenter__()
            except ImportError:
                logger.error("aioboto3 not installed - SQS consumer disabled")
                return None
        return self._sqs_client

    async def start(self) -> None:
        """Start consuming messages from SQS."""
        if self._running:
            logger.warning("SQS consumer already running")
            return

        self._running = True
        logger.info(f"Starting SQS consumer for queue: {self.queue_url}")

        while self._running:
            try:
                await self._poll_messages()
            except asyncio.CancelledError:
                logger.info("SQS consumer cancelled")
                break
            except Exception as e:
                logger.error(f"SQS consumer error: {e}", exc_info=True)
                self._error_count += 1
                # Back off on errors
                await asyncio.sleep(5)

    async def stop(self) -> None:
        """Stop the consumer."""
        self._running = False
        if self._sqs_client is not None:
            await self._sqs_client.__aexit__(None, None, None)
            self._sqs_client = None
        logger.info(
            f"SQS consumer stopped. Processed: {self._processed_count}, Errors: {self._error_count}"
        )

    async def _poll_messages(self) -> None:
        """Poll SQS for messages and process them."""
        client = await self._get_sqs_client()
        if client is None:
            # SQS not available, fall back to sleeping
            await asyncio.sleep(10)
            return

        try:
            response = await client.receive_message(
                QueueUrl=self.queue_url,
                MaxNumberOfMessages=self.max_messages,
                WaitTimeSeconds=self.wait_time_seconds,
                VisibilityTimeout=self.visibility_timeout,
                MessageAttributeNames=["All"],
            )

            messages = response.get("Messages", [])

            for message in messages:
                try:
                    await self._process_message(message)
                    # Delete successfully processed message
                    await client.delete_message(
                        QueueUrl=self.queue_url,
                        ReceiptHandle=message["ReceiptHandle"],
                    )
                    self._processed_count += 1
                except Exception as e:
                    logger.error(f"Failed to process message: {e}", exc_info=True)
                    self._error_count += 1
                    # Move to dead letter queue if available
                    if self.dead_letter_queue_url:
                        await self._send_to_dlq(message, str(e))

        except Exception as e:
            logger.error(f"Failed to poll SQS: {e}", exc_info=True)
            raise

    async def _process_message(self, message: dict) -> None:
        """
        Process a single SQS message.

        1. Parse the event from the message
        2. Persist to event store
        3. Broadcast via WebSocket
        """
        body = message.get("Body", "{}")

        # SNS wraps the message, unwrap it
        try:
            sns_message = json.loads(body)
            if "Message" in sns_message:
                # This is an SNS notification
                event_json = sns_message["Message"]
                if isinstance(event_json, str):
                    event_data = json.loads(event_json)
                else:
                    event_data = event_json
            else:
                # Direct SQS message
                event_data = sns_message
        except json.JSONDecodeError as e:
            logger.error(f"Invalid JSON in SQS message: {e}")
            raise

        # Extract the actual event
        event = event_data.get("event", event_data)
        target_rooms = event_data.get("target_rooms", [])

        # Parse and validate the event
        metadata = event.get("metadata", {})
        event_type = metadata.get("event_type")

        if not event_type:
            logger.warning("Message missing event_type, skipping")
            return

        # Persist to event store
        await self._persist_event(event)

        # Broadcast via WebSocket
        await self._broadcast_event(event, target_rooms)

    async def _persist_event(self, event: dict) -> None:
        """Persist event to the database."""
        try:
            metadata = event.get("metadata", {})

            session = AsyncSessionLocal()
            try:
                db_event = BookingEvent(
                    event_id=UUID(metadata.get("event_id")),
                    booking_id=UUID(metadata.get("booking_id")),
                    event_type=metadata.get("event_type"),
                    event_data=event,
                    actor_id=UUID(metadata.get("actor_id")),
                    actor_role=metadata.get("actor_role"),
                    synced_from_offline=metadata.get("synced_from_offline", False),
                    original_timestamp=metadata.get("original_timestamp"),
                )
                session.add(db_event)
                await session.commit()
                logger.debug(f"Persisted event: {metadata.get('event_type')}")
            finally:
                await session.close()

        except Exception as e:
            logger.error(f"Failed to persist event: {e}", exc_info=True)
            # Don't fail the message processing for persistence errors

    async def _broadcast_event(self, event: dict, target_rooms: list[str]) -> None:
        """Broadcast event to WebSocket clients."""
        manager = get_websocket_manager()

        metadata = event.get("metadata", {})

        # Promote event_id for deduplication (required by send_event_with_deduplication)
        event_id = metadata.get("event_id") or event.get("event_id")
        ws_message = {
            "type": "event",
            "event_type": metadata.get("event_type"),
            "data": event,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "event_id": event_id,
        }

        if target_rooms:
            sent = 0
            # send with dedup per room to leverage global + per-connection dedup
            for room in target_rooms:
                sent += await manager.send_event_with_deduplication(
                    room=room, event=ws_message
                )
            logger.debug(
                f"Broadcast event to {sent} connections via {len(target_rooms)} rooms"
            )
        else:
            # Fallback: broadcast to booking-specific rooms
            booking_id = metadata.get("booking_id")
            if booking_id:
                rooms = [
                    f"booking:{booking_id}:all",
                ]
                sent = await manager.send_event_with_deduplication(
                    room=rooms[0], event=ws_message
                )
                logger.debug(f"Broadcast event to {sent} connections (fallback)")

    async def _send_to_dlq(self, message: dict, error: str) -> None:
        """Send failed message to dead letter queue."""
        if not self.dead_letter_queue_url:
            return

        client = await self._get_sqs_client()
        if client is None:
            return

        try:
            dlq_body = {
                "original_message": message.get("Body"),
                "error": error,
                "failed_at": datetime.now(timezone.utc).isoformat(),
            }

            await client.send_message(
                QueueUrl=self.dead_letter_queue_url,
                MessageBody=json.dumps(dlq_body),
            )
            logger.info("Sent failed message to DLQ")

        except Exception as e:
            logger.error(f"Failed to send to DLQ: {e}")

    @property
    def stats(self) -> dict:
        """Get consumer statistics."""
        return {
            "running": self._running,
            "processed_count": self._processed_count,
            "error_count": self._error_count,
            "queue_url": self.queue_url,
        }


def get_sqs_consumer() -> Optional[SQSConsumer]:
    """Get the global SQS consumer instance."""
    global _consumer

    if _consumer is None and settings.SQS_WEBSOCKET_EVENTS_QUEUE_URL:
        _consumer = SQSConsumer(
            queue_url=settings.SQS_WEBSOCKET_EVENTS_QUEUE_URL,
            dead_letter_queue_url=settings.SQS_EVENTS_DEAD_LETTER_QUEUE_URL or None,
        )

    return _consumer


async def start_sqs_consumer() -> None:
    """Start the SQS consumer as a background task."""
    global _consumer_task

    if settings.EVENTS_LOCAL_MODE:
        logger.info("Local mode enabled - SQS consumer disabled")
        return

    if not settings.SQS_WEBSOCKET_EVENTS_QUEUE_URL:
        logger.warning(
            "SQS_WEBSOCKET_EVENTS_QUEUE_URL not configured - consumer disabled"
        )
        return

    consumer = get_sqs_consumer()
    if consumer is None:
        return

    if _consumer_task is not None:
        logger.warning("SQS consumer task already running")
        return

    _consumer_task = asyncio.create_task(consumer.start())
    logger.info("SQS consumer task started")


async def stop_sqs_consumer() -> None:
    """Stop the SQS consumer."""
    global _consumer, _consumer_task

    if _consumer is not None:
        await _consumer.stop()
        _consumer = None

    if _consumer_task is not None:
        _consumer_task.cancel()
        try:
            await _consumer_task
        except asyncio.CancelledError:
            pass
        _consumer_task = None

    logger.info("SQS consumer stopped")
