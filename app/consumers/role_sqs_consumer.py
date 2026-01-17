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
from sqlalchemy.ext.asyncio import AsyncSession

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

    def __init__(self, role: str, queue_url: str):
        """
        Initialize role-based consumer.

        Args:
            role: User role (customer, driver, admin)
            queue_url: SQS queue URL for this role
        """
        self.role = role
        self.queue_url = queue_url
        self.running = False
        self.session = aioboto3.Session()
        self.ws_manager = get_websocket_manager()
        self._sqs_client = None  # Will be set when consumer starts
        self._db_session: Optional[AsyncSession] = (
            None  # FIX #3: Reuse DB session per consumer
        )
        self._should_poll = (
            True  # Start polling by default (will disable after consecutive failures)
        )
        self._consecutive_no_delivery = 0  # Track consecutive failed deliveries
        self._region: Optional[str] = None  # Will be set when consumer starts
        logger.info(
            f"[{self.role.upper()}] Initialized SQS consumer for queue: {queue_url}"
        )

    async def start(self):
        """Start consuming messages from the queue."""
        self.running = True
        logger.info(
            f"[{self.role.upper()}] 🚀 Starting SQS consumer for queue: {self.queue_url}"
        )

        # FIX #3: Create single DB session for this consumer's lifetime
        # pyrefly: ignore [bad-context-manager]
        async with AsyncSessionLocal() as db_session:
            # pyrefly: ignore [bad-assignment]
            self._db_session = db_session

            # Use AWS_SQS_REGION or AWS_REGION, fallback to extracting from queue URL
            region = (
                settings.AWS_SQS_REGION
                or settings.AWS_REGION
                or settings.AWS_SNS_REGION
            )
            # If still no region, try to extract from queue URL
            if not region and self.queue_url:
                # Extract region from queue URL: https://sqs.REGION.amazonaws.com/...
                try:
                    parts = self.queue_url.split("sqs.")[1].split(".amazonaws.com")[0]
                    if parts:
                        region = parts
                except (IndexError, AttributeError):
                    pass

            if not region:
                region = "me-central-1"  # Default fallback

            self._region = region  # Store for error logging

            logger.info(
                f"[{self.role.upper()}] Using AWS region: {self._region} for queue: {self.queue_url}"
            )

            async with self.session.client(
                "sqs",
                region_name=self._region,
            ) as sqs_client:
                self._sqs_client = sqs_client  # Store for immediate poll
                logger.info(
                    f"[{self.role.upper()}] Consumer loop started with dedicated DB session, beginning polling..."
                )
                while self.running:
                    try:
                        await self._poll_messages(sqs_client)
                    except Exception as e:
                        logger.error(
                            f"[{self.role.upper()}] Error in consumer loop: {e}",
                            exc_info=True,
                        )
                        await asyncio.sleep(5)  # Back off on errors
                logger.info(f"[{self.role.upper()}] Consumer loop stopped")
                self._sqs_client = None  # Clear when stopped

            self._db_session = None  # Clear DB session

    async def stop(self):
        """Stop consuming messages."""
        logger.info(f"[{self.role.upper()}] Stopping SQS consumer...")
        self.running = False

    async def _poll_messages(self, sqs_client):
        """
        Poll messages from SQS queue with long polling.

        Only polls if we should be polling (enabled by recent connections).

        Args:
            sqs_client: Async SQS client
        """
        # Check if we should poll (disabled after many failed deliveries, re-enabled on reconnection)
        if not self._should_poll:
            logger.debug(
                f"[{self.role.upper()}] Polling paused - no active connections detected "
                f"(will resume when connection established)"
            )
            await asyncio.sleep(
                30
            )  # Sleep 30s when polling disabled (will resume on reconnect)
            return

        try:
            response = await sqs_client.receive_message(
                QueueUrl=self.queue_url,
                MaxNumberOfMessages=10,  # Process up to 10 messages at a time
                WaitTimeSeconds=20,  # FIX #4: Long polling (20s) reduces AWS API calls & costs
                VisibilityTimeout=346,  # ~6 minutes - allows 4 days retention with maxReceiveCount=1000 (AWS max)
                MessageAttributeNames=["All"],
                AttributeNames=["All"],
            )

            messages = response.get("Messages", [])

            if not messages:
                # Log periodically (every 10th poll) to avoid spam but show activity
                if not hasattr(self, "_poll_count"):
                    self._poll_count = 0
                self._poll_count = (self._poll_count or 0) + 1
                if self._poll_count % 10 == 0:
                    logger.debug(
                        f"[{self.role.upper()}] No messages in queue (polling continues... poll #{self._poll_count})"
                    )
                return  # No messages, long poll will retry

            logger.info(
                f"[{self.role.upper()}] 📨 Received {len(messages)} messages from queue {self.queue_url}"
            )

            # Sort messages by timestamp to maintain event order
            sorted_messages = await self._sort_messages_by_timestamp(messages)

            # Process messages sequentially to maintain order
            for msg in sorted_messages:
                delivered = await self._process_message(sqs_client, msg)

                # Track delivery success to determine if polling should continue
                if delivered:
                    self._consecutive_no_delivery = 0  # Reset on successful delivery
                else:
                    self._consecutive_no_delivery += 1

            # Disable polling after many consecutive failed deliveries (no active connections)
            # 20 failed deliveries = 6-30 minutes depending on traffic:
            # - High traffic (20 different events): ~6-10 minutes until pause
            # - Low traffic (1 event retrying): ~30 minutes until pause
            # - Typical scenario: ~10-15 minutes until pause
            # After pause, polling resumes only when user reconnects
            if self._consecutive_no_delivery >= 20:
                self._should_poll = False
                logger.info(
                    f"[{self.role.upper()}] 🛑 Pausing polling - no successful deliveries after "
                    f"{self._consecutive_no_delivery} attempts (no active connections). "
                    f"Polling will resume on next WebSocket connection."
                )
                self._consecutive_no_delivery = 0  # Reset counter

        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "Unknown")
            error_msg = e.response.get("Error", {}).get("Message", str(e))
            logger.error(
                f"[{self.role.upper()}] SQS receive error: {error_code} - {error_msg} "
                f"(Queue: {self.queue_url}, Region: {self._region or 'unknown'})"
            )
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
                # Event structure can be:
                # 1. {"event": {"metadata": {"timestamp": "..."}}, ...} (from SNS)
                # 2. {"timestamp": "...", "event_data": {...}} (legacy)
                timestamp = None

                # Try multiple paths to find timestamp
                if "event" in event and "metadata" in event["event"]:
                    # New structure: event.metadata.timestamp
                    timestamp = event["event"]["metadata"].get("timestamp")
                elif "timestamp" in event:
                    # Direct timestamp field
                    timestamp = event["timestamp"]
                elif "event_data" in event and "event" in event["event_data"]:
                    # Legacy structure: event_data.event.metadata.timestamp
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

    async def _process_message(self, sqs_client, message: Dict[str, Any]) -> bool:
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

        Returns:
            bool: True if message was delivered successfully, False otherwise
        """
        receipt_handle = message["ReceiptHandle"]
        message_id = message["MessageId"]

        logger.debug(f"[{self.role.upper()}] 🔄 Processing message {message_id[:8]}...")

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

            # Try multiple paths to get target_rooms (handle different event structures)
            target_rooms = (
                event_data.get(
                    "target_rooms", []
                )  # From event_data (ops-tracking structure)
                or event.get(
                    "target_rooms", []
                )  # From top level (booking-engagement structure)
                or []
            )

            # DEBUG: Log event structure to understand the issue
            logger.debug(f"[{self.role.upper()}] Event keys: {list(event.keys())}")
            if "event_data" in event:
                logger.debug(
                    f"[{self.role.upper()}] event_data keys: {list(event_data.keys())}"
                )
            logger.debug(
                f"[{self.role.upper()}] target_rooms (from event_data): {event_data.get('target_rooms', [])}"
            )
            logger.debug(
                f"[{self.role.upper()}] target_rooms (from event top-level): {event.get('target_rooms', [])}"
            )
            logger.debug(
                f"[{self.role.upper()}] Final target_rooms used: {target_rooms}"
            )

            # Filter to only rooms for this consumer's role
            # Room formats: "booking:xxx:customer", "admin:dashboard:xxx", "driver:xxx", "customer:xxx", "service_center:xxx", "company:xxx"
            role_specific_rooms = []
            for room in target_rooms:
                if self.role == "admin" and room.startswith("admin:"):
                    role_specific_rooms.append(room)
                elif self.role in ("customer", "driver"):
                    # Match both patterns: "booking:xxx:role" and "role:xxx"
                    # Also match "booking:xxx:all" for customer/driver individual booking subscriptions
                    if (
                        f":{self.role}" in room
                        or room.startswith(f"{self.role}:")
                        or ":all"
                        in room  # booking:xxx:all for individual booking watchers
                    ):
                        role_specific_rooms.append(room)
                elif self.role in ("service_center", "company"):
                    # Service center and company subscribe to aggregated rooms (service_center:xxx, company:xxx:bookings)
                    # They do NOT use individual booking rooms (booking:xxx:all)
                    if f":{self.role}" in room or room.startswith(f"{self.role}:"):
                        role_specific_rooms.append(room)
                        match_reason = (
                            f":{self.role} in room"
                            if f":{self.role}" in room
                            else f"room.startswith({self.role}:)"
                        )
                        logger.debug(
                            f"[{self.role.upper()}] ✅ Matched room: {room} (matched via: {match_reason})"
                        )
                    else:
                        logger.debug(
                            f"[{self.role.upper()}] ❌ Filtered out room: {room} "
                            f"(doesn't match {self.role} pattern)"
                        )

            logger.debug(
                f"[{self.role.upper()}] Processing event: {event_type} "
                f"for rooms: {role_specific_rooms} (filtered from {len(target_rooms)} total)"
            )

            # Log when role_specific_rooms is empty (especially for company)
            if not role_specific_rooms:
                logger.warning(
                    f"[{self.role.upper()}] ⚠️ No matching rooms found for event {event_type}! "
                    f"Target rooms were: {target_rooms}. "
                    f"This event will be skipped for {self.role} role."
                )
                # Skip processing if no matching rooms
                return

            # Attempt WebSocket delivery
            logger.debug(
                f"[{self.role.upper()}] Attempting WebSocket delivery to rooms: {role_specific_rooms}"
            )
            ws_delivered = await self._try_websocket_delivery(
                event, role_specific_rooms
            )
            logger.debug(
                f"[{self.role.upper()}] WebSocket delivery result: {ws_delivered}"
            )

            # Update delivery status in event_log
            # NOTE: We do NOT mark rooms as delivered_to_websocket when delivering via SQS
            # because multiple users might be in the same room and connect at different times.
            # The delivered_to_websocket field is only used for direct WebSocket deliveries.
            await self._update_delivery_status(
                event_id=event.get("event_data", {})
                .get("event", {})
                .get("metadata", {})
                .get("event_id"),
                ws_delivered=False,  # Don't mark as delivered to avoid blocking other users
                role=self.role,
            )

            # Only delete if successfully delivered to at least one WebSocket connection
            if ws_delivered:
                await sqs_client.delete_message(
                    QueueUrl=self.queue_url, ReceiptHandle=receipt_handle
                )
                logger.debug(
                    f"[{self.role.upper()}] ✅ Delivered and deleted message {message_id}"
                )
                return True  # Successfully delivered
            else:
                # Option B: Check if connections exist NOW before leaving in timeout
                # This handles the case where user connects while message is being processed
                # Add a small delay to catch connections that register just after processing starts
                await asyncio.sleep(0.5)  # Give time for connections to register

                has_connections_now = False
                for room in role_specific_rooms:
                    if self.ws_manager.has_connections(room):
                        has_connections_now = True
                        logger.info(
                            f"[{self.role.upper()}] 🔍 Found connections in room {room} after delay"
                        )
                        break

                if has_connections_now:
                    # Connections exist now - try delivery again
                    logger.info(
                        f"[{self.role.upper()}] 🔄 Connections found after initial check - retrying delivery for {message_id}"
                    )
                    ws_delivered_retry = await self._try_websocket_delivery(
                        event, role_specific_rooms
                    )
                    if ws_delivered_retry:
                        await sqs_client.delete_message(
                            QueueUrl=self.queue_url, ReceiptHandle=receipt_handle
                        )
                        logger.info(
                            f"[{self.role.upper()}] ✅ Delivered on retry and deleted message {message_id}"
                        )
                        return True  # Message delivered successfully
                    else:
                        logger.info(
                            f"[{self.role.upper()}] ⚠️ Retry delivery failed (connections may have disconnected)"
                        )

                # No connections - use exponential backoff visibility timeout
                # This allows fast reconnection (5-30s) while preventing infinite loops
                try:
                    # Get how many times this message has been received from SQS
                    receive_count = int(
                        message.get("Attributes", {}).get("ApproximateReceiveCount", 1)
                    )

                    # Exponential backoff: 5s, 10s, 20s, 40s, 80s, then cap at 120s
                    # This gives fast reconnection for short disconnects while avoiding loops
                    visibility_timeout = min(5 * (2 ** (receive_count - 1)), 120)

                    await sqs_client.change_message_visibility(
                        QueueUrl=self.queue_url,
                        ReceiptHandle=receipt_handle,
                        VisibilityTimeout=visibility_timeout,
                    )
                    logger.info(
                        f"[{self.role.upper()}] ⚠️ No connections - set {visibility_timeout}s visibility timeout "
                        f"(attempt #{receive_count}, exponential backoff)"
                    )
                except Exception as e:
                    logger.warning(
                        f"[{self.role.upper()}] Failed to set visibility timeout: {e}"
                    )

                return False  # No delivery made

        except json.JSONDecodeError as e:
            logger.error(
                f"[{self.role.upper()}] Failed to parse message {message_id}: {e}"
            )
            # Delete malformed messages (they won't fix themselves)
            await sqs_client.delete_message(
                QueueUrl=self.queue_url, ReceiptHandle=receipt_handle
            )
            return False  # Malformed message, count as no delivery

        except Exception as e:
            logger.error(
                f"[{self.role.upper()}] Error processing message {message_id}: {e}",
                exc_info=True,
            )
            # Don't delete - let it retry (will go to DLQ after max retries)
            return False  # Error processing, count as no delivery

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
                logger.debug(f"[{self.role.upper()}] Sending to room: {room}")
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

        # FIX #3: Use consumer's dedicated DB session instead of creating new one
        if not self._db_session:
            logger.warning(
                f"[{self.role.upper()}] No DB session available for updating delivery status"
            )
            return

        try:
            # Get the event to find target_rooms
            from sqlalchemy import select

            result = await self._db_session.execute(
                select(EventLog).where(EventLog.event_id == UUID(event_id))
            )
            event_log = result.scalar_one_or_none()

            if not event_log:
                logger.warning(
                    f"[{self.role.upper()}] Event {event_id} not found in event_log"
                )
                return

            # Update delivered_to_sqs list
            current_sqs_delivered = event_log.delivered_to_sqs or []
            if f"{role}:sqs" not in current_sqs_delivered:
                current_sqs_delivered.append(f"{role}:sqs")

            # Update delivered_to_websocket if WebSocket delivery succeeded
            current_ws_delivered = event_log.delivered_to_websocket or []
            if ws_delivered:
                # Add role-specific rooms that were delivered
                target_rooms = event_log.target_rooms or []
                for room in target_rooms:
                    # Only add rooms that match this role
                    room_lower = room.lower()
                    if (
                        (role == "customer" and ":customer" in room_lower)
                        or (role == "driver" and ":driver" in room_lower)
                        or (role == "admin" and room_lower.startswith("admin:"))
                        or (
                            role == "service_center"
                            and room_lower.startswith("service_center:")
                        )
                        or (role == "company" and room_lower.startswith("company:"))
                        or ":all" in room_lower
                    ):
                        if room not in current_ws_delivered:
                            current_ws_delivered.append(room)

            # Update both fields
            stmt = (
                update(EventLog)
                .where(EventLog.event_id == UUID(event_id))
                .values(
                    delivered_to_sqs=current_sqs_delivered,
                    delivered_to_websocket=current_ws_delivered,
                )
            )
            await self._db_session.execute(stmt)
            await self._db_session.commit()

            logger.debug(
                f"[{self.role.upper()}] Updated delivery status for event {event_id}: "
                f"ws_delivered={ws_delivered}, delivered_rooms={current_ws_delivered}"
            )

        except Exception as e:
            logger.error(
                f"[{self.role.upper()}] Failed to update delivery status: {e}",
                exc_info=True,
            )
            # Rollback on error
            await self._db_session.rollback()

    async def trigger_immediate_poll(self):
        """
        Trigger an immediate SQS poll to deliver pending messages.

        This is called when a WebSocket connection is established to ensure
        immediate delivery of events that were queued while the user was offline.

        Strategy:
        1. Check if connections exist for this role FIRST
        2. Check queue attributes to see if messages exist (visible or in-flight)
        3. If connections exist and messages exist, try to receive them
        4. For in-flight messages: wait and retry (they're locked by regular consumer)
        5. Process and deliver all received messages
        """
        # Re-enable polling since a connection was just established
        self._should_poll = True
        self._consecutive_no_delivery = 0
        logger.info(
            f"[{self.role.upper()}] ✅ Polling re-enabled (WebSocket connection established)"
        )

        if not self._sqs_client:
            logger.warning(
                f"[{self.role.upper()}] Cannot trigger immediate poll - SQS client not available"
            )
            return

        try:
            logger.info(
                f"[{self.role.upper()}] 🔄 Triggering immediate poll for fast reconnection delivery"
            )

            # Step 1: Check if we have any active connections for this role
            # This determines if we should even try to get messages
            has_any_connections = False
            if self.role == "company":
                # For company, check all company rooms (we don't know specific company_id here)
                # We'll check per-message later
                has_any_connections = True  # Assume yes if company reconnected
            elif self.role in ("customer", "driver"):
                # Check if any user of this role has connections
                # This is approximate - we'll verify per-message
                has_any_connections = True  # Assume yes if user reconnected
            elif self.role == "admin":
                has_any_connections = any(
                    self.ws_manager.has_connections(room)
                    for room in [
                        "admin:dashboard:bookings",
                        "admin:dashboard:dispatches",
                    ]
                )
            else:
                has_any_connections = True  # Default: assume connections exist

            if not has_any_connections:
                logger.info(
                    f"[{self.role.upper()}] No active connections found - skipping immediate poll"
                )
                return

            # Step 2: Check queue attributes to see if messages exist
            logger.info(
                f"[{self.role.upper()}] Step 1: Checking queue attributes for messages..."
            )

            try:
                queue_attrs = await self._sqs_client.get_queue_attributes(
                    QueueUrl=self.queue_url,
                    AttributeNames=[
                        "ApproximateNumberOfMessages",
                        "ApproximateNumberOfMessagesNotVisible",
                    ],
                )
                visible_count = int(
                    queue_attrs.get("Attributes", {}).get(
                        "ApproximateNumberOfMessages", 0
                    )
                )
                in_flight_count = int(
                    queue_attrs.get("Attributes", {}).get(
                        "ApproximateNumberOfMessagesNotVisible", 0
                    )
                )
                total_count = visible_count + in_flight_count

                logger.info(
                    f"[{self.role.upper()}] Queue status: {visible_count} visible, {in_flight_count} in-flight "
                    f"(locked by regular consumer), {total_count} total"
                )

                if total_count == 0:
                    logger.info(
                        f"[{self.role.upper()}] No messages in queue - nothing to deliver"
                    )
                    return
            except Exception as e:
                logger.warning(
                    f"[{self.role.upper()}] Failed to get queue attributes: {e}",
                    exc_info=True,
                )
                # Continue anyway - try to receive messages

            # Step 3: Try to receive visible messages first
            logger.info(
                f"[{self.role.upper()}] Step 2: Attempting to receive visible messages..."
            )

            response = await self._sqs_client.receive_message(
                QueueUrl=self.queue_url,
                MaxNumberOfMessages=10,
                WaitTimeSeconds=0,
                VisibilityTimeout=346,
                MessageAttributeNames=["All"],
                AttributeNames=["All"],
            )

            messages = response.get("Messages", [])

            if messages:
                logger.info(
                    f"[{self.role.upper()}] ⚡ Found {len(messages)} visible messages, processing..."
                )
                sorted_messages = await self._sort_messages_by_timestamp(messages)
                for msg in sorted_messages:
                    await self._process_message(self._sqs_client, msg)

                # If we got messages, check if there are more
                if len(messages) == 10:  # Got max messages, might be more
                    logger.info(
                        f"[{self.role.upper()}] Received max messages (10) - may be more, will retry..."
                    )
                    # Recursively call to get more messages
                    await asyncio.sleep(0.5)
                    await self.trigger_immediate_poll()
                return

            # Step 4: No visible messages, but in-flight messages exist
            # These are locked by regular consumer - wait and retry until they become available
            if in_flight_count > 0:
                logger.info(
                    f"[{self.role.upper()}] Step 3: Found {in_flight_count} messages in-flight (locked by regular consumer) - "
                    f"waiting for them to become available (5-120s exponential backoff)..."
                )

                # Wait and retry to catch messages as regular consumer releases them
                # Messages use exponential backoff: 5s → 10s → 20s → 40s → 80s → 120s
                # For quick reconnects (15s), first attempt uses 5s timeout
                max_retries = 5
                retry_delays = [
                    0.5,
                    1.0,
                    1.5,
                    2.0,
                    3.0,
                ]  # Max ~8s total wait time

                for retry_num in range(max_retries):
                    await asyncio.sleep(retry_delays[retry_num])

                    # Check queue status
                    try:
                        queue_attrs = await self._sqs_client.get_queue_attributes(
                            QueueUrl=self.queue_url,
                            AttributeNames=[
                                "ApproximateNumberOfMessages",
                                "ApproximateNumberOfMessagesNotVisible",
                            ],
                        )
                        current_visible = int(
                            queue_attrs.get("Attributes", {}).get(
                                "ApproximateNumberOfMessages", 0
                            )
                        )
                        current_in_flight = int(
                            queue_attrs.get("Attributes", {}).get(
                                "ApproximateNumberOfMessagesNotVisible", 0
                            )
                        )

                        if current_visible == 0 and current_in_flight == 0:
                            logger.info(
                                f"[{self.role.upper()}] All messages processed - no more messages in queue"
                            )
                            return

                        logger.debug(
                            f"[{self.role.upper()}] Retry {retry_num + 1}: Queue has {current_visible} visible, "
                            f"{current_in_flight} in-flight messages"
                        )
                    except Exception as e:
                        logger.debug(
                            f"[{self.role.upper()}] Failed to check queue: {e}"
                        )

                    # Try to receive messages (they may have become visible)
                    retry_response = await self._sqs_client.receive_message(
                        QueueUrl=self.queue_url,
                        MaxNumberOfMessages=10,
                        WaitTimeSeconds=0,
                        VisibilityTimeout=346,
                        MessageAttributeNames=["All"],
                        AttributeNames=["All"],
                    )
                    retry_messages = retry_response.get("Messages", [])

                    if retry_messages:
                        logger.info(
                            f"[{self.role.upper()}] ⚡ Found {len(retry_messages)} messages after retry {retry_num + 1} "
                            f"(became available from regular consumer)"
                        )
                        sorted_messages = await self._sort_messages_by_timestamp(
                            retry_messages
                        )
                        for msg in sorted_messages:
                            await self._process_message(self._sqs_client, msg)

                        # Check if there are more messages
                        if len(retry_messages) == 10:
                            logger.info(
                                f"[{self.role.upper()}] Got max messages - may be more, continuing to poll..."
                            )
                            # Continue retrying to get more
                            continue
                        else:
                            # Got all messages
                            return

                    logger.debug(
                        f"[{self.role.upper()}] Retry {retry_num + 1}/{max_retries}: No messages yet "
                        f"(waited {sum(retry_delays[: retry_num + 1])}s total)"
                    )

                logger.info(
                    f"[{self.role.upper()}] Finished retrying - waited {sum(retry_delays)}s total. "
                    f"Messages may still be locked by regular consumer."
                )
                return

            # No in-flight messages and no visible messages - nothing to do
            logger.info(
                f"[{self.role.upper()}] No messages to deliver (no visible, no in-flight)"
            )
            return

        except Exception as e:
            logger.error(
                f"[{self.role.upper()}] ❌ Error in immediate poll: {e}",
                exc_info=True,
            )
            # Log the full traceback for debugging
            import traceback

            logger.error(
                f"[{self.role.upper()}] Full traceback:\n{traceback.format_exc()}"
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
    # Support both naming conventions: prefer deployed env vars, fallback to _EVENTS suffix
    role_queues = [
        {
            "role": "customer",
            "queue_url": settings.SQS_CUSTOMER_QUEUE_URL,
        },
        {
            "role": "driver",
            "queue_url": settings.SQS_DRIVER_QUEUE_URL,
        },
        {
            "role": "admin",
            "queue_url": settings.SQS_ADMIN_QUEUE_URL,
        },
        {
            "role": "service_center",
            "queue_url": settings.SQS_SERVICE_CENTER_QUEUE_URL,
        },
        {
            "role": "company",
            "queue_url": settings.SQS_COMPANY_QUEUE_URL,
        },
    ]

    # Create and start consumers
    for config in role_queues:
        if not config["queue_url"]:
            logger.warning(
                f"⚠️ Queue URL not configured for role: {config['role']} - skipping consumer"
            )
            continue

        logger.info(
            f"📦 Creating consumer for role: {config['role']}, queue: {config['queue_url']}"
        )
        consumer = RoleSQSConsumer(
            role=config["role"],
            queue_url=config["queue_url"],
        )

        _consumers[config["role"]] = consumer

        # Start consumer in background task
        task = asyncio.create_task(consumer.start())
        _consumer_tasks.append(task)

    logger.info(
        f"✅ Started {len(_consumers)} role-based SQS consumers: {list(_consumers.keys())}"
    )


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


async def trigger_immediate_poll_for_role(role: str):
    """
    Trigger immediate SQS poll for a specific role.

    This is called when a WebSocket connection is established to ensure
    immediate delivery of events that were queued while the user was offline.

    Args:
        role: User role (customer, driver, admin, service_center, company)
    """
    global _consumers

    consumer = _consumers.get(role)
    if not consumer:
        logger.debug(f"No consumer found for role: {role}")
        return

    try:
        await consumer.trigger_immediate_poll()
    except Exception as e:
        logger.error(
            f"Failed to trigger immediate poll for role {role}: {e}",
            exc_info=True,
        )
