"""
AWS SNS/SQS utilities for Hakim event persistence and guaranteed delivery.

This module provides utilities for:
- Publishing events to SNS topics (fan-out)
- Managing SQS queues for offline event storage
- Consuming events from SQS queues
- Event deduplication

Uses boto3 with IAM role-based authentication (no explicit credentials needed).
"""

import boto3
import json
import hashlib
import logging
from botocore.exceptions import ClientError
from botocore.config import Config
from typing import Optional, Dict, Any, List
from datetime import datetime, timezone
from uuid import UUID

from app.core.config import settings

logger = logging.getLogger(__name__)

# AWS Region for offline deployment (from settings)
# Support multiple environment variable names for flexibility
AWS_REGION = (
    settings.AWS_REGION
    or settings.AWS_SQS_REGION
    or settings.AWS_SNS_REGION
    or "me-central-1"  # Default fallback
)

# SNS Topic name (from settings)
SNS_TOPIC_BOOKING_EVENTS = settings.AWS_SNS_TOPIC_NAME


class AWSMessagingClient:
    """AWS SNS/SQS client wrapper for event messaging."""

    def __init__(self):
        """Initialize SNS and SQS clients with IAM role-based authentication."""
        try:
            # Configure boto3 to use settings region
            config = Config(
                region_name=AWS_REGION,
                retries={"max_attempts": 3, "mode": "adaptive"},
            )

            self.sns_client = boto3.client("sns", region_name=AWS_REGION, config=config)
            self.sqs_client = boto3.client("sqs", region_name=AWS_REGION, config=config)
            self.region = AWS_REGION

            # Cache for topic ARNs and queue URLs
            self._topic_arns: Dict[str, str] = {}
            self._queue_urls: Dict[str, str] = {}

            logger.info(f"AWS Messaging clients initialized for region: {AWS_REGION}")
        except Exception as e:
            logger.error(f"Failed to initialize AWS Messaging clients: {e}")
            raise

    # =====================================================================
    # SNS OPERATIONS
    # =====================================================================

    def get_or_create_topic(self, topic_name: str) -> Optional[str]:
        """
        Get existing SNS topic ARN or create if doesn't exist.

        Args:
            topic_name: Name of the SNS topic

        Returns:
            str: Topic ARN if successful, None otherwise
        """
        # Check cache first
        if topic_name in self._topic_arns:
            return self._topic_arns[topic_name]

        try:
            # First, try to create topic without tags (works for both new and existing topics)
            response = self.sns_client.create_topic(Name=topic_name)
            topic_arn = response["TopicArn"]
            self._topic_arns[topic_name] = topic_arn

            logger.info(f"SNS topic ready: {topic_name} (ARN: {topic_arn})")
            return topic_arn

        except ClientError as e:
            logger.error(f"Failed to get/create SNS topic {topic_name}: {e}")
            return None
        except Exception as e:
            logger.error(f"Unexpected error with SNS topic {topic_name}: {e}")
            return None

    def publish_to_sns(
        self,
        topic_name: str,
        message: Dict[str, Any],
        message_attributes: Optional[Dict[str, Any]] = None,
        deduplication_id: Optional[str] = None,
    ) -> bool:
        """
        Publish a message to SNS topic.

        Args:
            topic_name: Name of the SNS topic
            message: Message payload (will be JSON serialized)
            message_attributes: Optional message attributes for filtering
            deduplication_id: Optional ID for deduplication

        Returns:
            bool: True if publish successful, False otherwise
        """
        topic_arn = self.get_or_create_topic(topic_name)
        if not topic_arn:
            return False

        try:
            # Convert UUID objects to strings in message
            message_json = json.dumps(message, default=str)

            # Prepare message attributes for SNS filtering
            sns_attributes = {}
            if message_attributes:
                for key, value in message_attributes.items():
                    # Handle list values as String.Array for SNS filter policies
                    if isinstance(value, list):
                        sns_attributes[key] = {
                            "DataType": "String.Array",
                            "StringValue": json.dumps(value),
                        }
                    else:
                        sns_attributes[key] = {
                            "DataType": "String",
                            "StringValue": str(value),
                        }

            # Add deduplication ID if provided
            if deduplication_id:
                sns_attributes["DeduplicationId"] = {
                    "DataType": "String",
                    "StringValue": deduplication_id,
                }

            # Publish to SNS
            response = self.sns_client.publish(
                TopicArn=topic_arn,
                Message=message_json,
                MessageAttributes=sns_attributes,
                Subject=f"Hakim Event: {message.get('event_type', 'unknown')}",
            )

            message_id = response["MessageId"]
            logger.debug(f"Published to SNS topic {topic_name}: MessageId={message_id}")
            return True

        except ClientError as e:
            logger.error(f"Failed to publish to SNS topic {topic_name}: {e}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error publishing to SNS {topic_name}: {e}")
            return False

    # =====================================================================
    # SQS OPERATIONS
    # =====================================================================

    def get_or_create_queue(
        self, queue_name: str, is_dlq: bool = False
    ) -> Optional[str]:
        """
        Get existing SQS queue URL or create if doesn't exist.

        Args:
            queue_name: Name of the SQS queue
            is_dlq: Whether this is a dead letter queue

        Returns:
            str: Queue URL if successful, None otherwise
        """
        # Check cache first
        if queue_name in self._queue_urls:
            return self._queue_urls[queue_name]

        try:
            # Try to get existing queue
            response = self.sqs_client.get_queue_url(QueueName=queue_name)
            queue_url = response["QueueUrl"]
            self._queue_urls[queue_name] = queue_url
            logger.info(f"Found existing SQS queue: {queue_name}")
            return queue_url

        except self.sqs_client.exceptions.QueueDoesNotExist:
            # Queue doesn't exist, create it
            return self._create_queue(queue_name, is_dlq)

        except ClientError as e:
            logger.error(f"Failed to get SQS queue {queue_name}: {e}")
            return None
        except Exception as e:
            logger.error(f"Unexpected error with SQS queue {queue_name}: {e}")
            return None

    def _create_queue(self, queue_name: str, is_dlq: bool = False) -> Optional[str]:
        """
        Create a new SQS queue.

        Args:
            queue_name: Name of the queue
            is_dlq: Whether this is a dead letter queue

        Returns:
            str: Queue URL if successful, None otherwise
        """
        try:
            attributes = {
                "MessageRetentionPeriod": "345600",  # 4 days
                "ReceiveMessageWaitTimeSeconds": "20",  # Long polling
                "VisibilityTimeout": "30",  # 30 seconds to process
            }

            # For regular queues (not DLQ), configure dead letter queue
            # Note: Legacy code - not used in role-based SQS architecture
            if not is_dlq:
                # Derive DLQ name from queue name by appending -dlq
                dlq_name = f"{queue_name}-dlq"
                dlq_url = self.get_or_create_queue(dlq_name, is_dlq=True)
                if dlq_url:
                    # Get DLQ ARN
                    dlq_attrs = self.sqs_client.get_queue_attributes(
                        QueueUrl=dlq_url, AttributeNames=["QueueArn"]
                    )
                    dlq_arn = dlq_attrs["Attributes"]["QueueArn"]

                    # Configure redrive policy
                    attributes["RedrivePolicy"] = json.dumps(
                        {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "3"}
                    )

            # Create queue
            response = self.sqs_client.create_queue(
                QueueName=queue_name,
                Attributes=attributes,
                tags={
                    "Project": "Hakim",
                    "Service": "booking-engagement",
                    "Purpose": "event-persistence",
                    "Type": "DLQ" if is_dlq else "Regular",
                },
            )

            queue_url = response["QueueUrl"]
            self._queue_urls[queue_name] = queue_url

            logger.info(f"Created SQS queue: {queue_name} (URL: {queue_url})")
            return queue_url

        except ClientError as e:
            logger.error(f"Failed to create SQS queue {queue_name}: {e}")
            return None
        except Exception as e:
            logger.error(f"Unexpected error creating SQS queue {queue_name}: {e}")
            return None

    def subscribe_queue_to_topic(
        self, queue_name: str, topic_name: str, filter_policy: Optional[Dict] = None
    ) -> bool:
        """
        Subscribe an SQS queue to an SNS topic.

        Args:
            queue_name: Name of the SQS queue
            topic_name: Name of the SNS topic
            filter_policy: Optional filter policy for message filtering

        Returns:
            bool: True if subscription successful, False otherwise
        """
        queue_url = self.get_or_create_queue(queue_name)
        topic_arn = self.get_or_create_topic(topic_name)

        if not queue_url or not topic_arn:
            return False

        try:
            # Get queue ARN
            queue_attrs = self.sqs_client.get_queue_attributes(
                QueueUrl=queue_url, AttributeNames=["QueueArn"]
            )
            queue_arn = queue_attrs["Attributes"]["QueueArn"]

            # Subscribe queue to topic
            subscription_attrs = {}
            if filter_policy:
                subscription_attrs["FilterPolicy"] = json.dumps(filter_policy)

            response = self.sns_client.subscribe(
                TopicArn=topic_arn,
                Protocol="sqs",
                Endpoint=queue_arn,
                Attributes=subscription_attrs,
                ReturnSubscriptionArn=True,
            )

            subscription_arn = response["SubscriptionArn"]

            # Update queue policy to allow SNS to send messages
            policy = {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Principal": {"Service": "sns.amazonaws.com"},
                        "Action": "sqs:SendMessage",
                        "Resource": queue_arn,
                        "Condition": {"ArnEquals": {"aws:SourceArn": topic_arn}},
                    }
                ],
            }

            self.sqs_client.set_queue_attributes(
                QueueUrl=queue_url, Attributes={"Policy": json.dumps(policy)}
            )

            logger.info(
                f"Subscribed queue {queue_name} to topic {topic_name} (Subscription ARN: {subscription_arn})"
            )
            return True

        except ClientError as e:
            logger.error(
                f"Failed to subscribe queue {queue_name} to topic {topic_name}: {e}"
            )
            return False
        except Exception as e:
            logger.error(
                f"Unexpected error subscribing queue {queue_name} to topic {topic_name}: {e}"
            )
            return False

    def send_to_queue(
        self,
        queue_name: str,
        message: Dict[str, Any],
        deduplication_id: Optional[str] = None,
    ) -> bool:
        """
        Send a message directly to SQS queue (bypass SNS).

        Args:
            queue_name: Name of the SQS queue
            message: Message payload
            deduplication_id: Optional deduplication ID

        Returns:
            bool: True if send successful, False otherwise
        """
        queue_url = self.get_or_create_queue(queue_name)
        if not queue_url:
            return False

        try:
            message_body = json.dumps(message, default=str)

            message_attrs = {}
            if deduplication_id:
                message_attrs["DeduplicationId"] = {
                    "DataType": "String",
                    "StringValue": deduplication_id,
                }

            response = self.sqs_client.send_message(
                QueueUrl=queue_url,
                MessageBody=message_body,
                MessageAttributes=message_attrs,
            )

            message_id = response["MessageId"]
            logger.debug(
                f"Sent message to SQS queue {queue_name}: MessageId={message_id}"
            )
            return True

        except ClientError as e:
            logger.error(f"Failed to send to SQS queue {queue_name}: {e}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error sending to SQS queue {queue_name}: {e}")
            return False

    def receive_from_queue(
        self,
        queue_name: str,
        max_messages: int = 10,
        wait_time: int = 20,
    ) -> List[Dict[str, Any]]:
        """
        Receive messages from SQS queue (long polling).

        Args:
            queue_name: Name of the SQS queue
            max_messages: Maximum number of messages to receive (1-10)
            wait_time: Long poll wait time in seconds (0-20)

        Returns:
            List of messages with their receipt handles
        """
        queue_url = self.get_or_create_queue(queue_name)
        if not queue_url:
            return []

        try:
            response = self.sqs_client.receive_message(
                QueueUrl=queue_url,
                MaxNumberOfMessages=min(max_messages, 10),
                WaitTimeSeconds=min(wait_time, 20),
                MessageAttributeNames=["All"],
            )

            messages = response.get("Messages", [])

            parsed_messages = []
            for msg in messages:
                try:
                    # Parse message body (could be from SNS or direct)
                    body = json.loads(msg["Body"])

                    # If from SNS, extract the actual message
                    if "Message" in body:
                        actual_message = json.loads(body["Message"])
                    else:
                        actual_message = body

                    parsed_messages.append(
                        {
                            "message": actual_message,
                            "receipt_handle": msg["ReceiptHandle"],
                            "message_id": msg["MessageId"],
                        }
                    )
                except json.JSONDecodeError:
                    logger.error(f"Failed to parse message from queue {queue_name}")
                    continue

            if parsed_messages:
                logger.debug(
                    f"Received {len(parsed_messages)} messages from queue {queue_name}"
                )

            return parsed_messages

        except ClientError as e:
            logger.error(f"Failed to receive from SQS queue {queue_name}: {e}")
            return []
        except Exception as e:
            logger.error(f"Unexpected error receiving from SQS queue {queue_name}: {e}")
            return []

    def delete_message(self, queue_name: str, receipt_handle: str) -> bool:
        """
        Delete a message from SQS queue after processing.

        Args:
            queue_name: Name of the SQS queue
            receipt_handle: Receipt handle from received message

        Returns:
            bool: True if deletion successful, False otherwise
        """
        queue_url = self.get_or_create_queue(queue_name)
        if not queue_url:
            return False

        try:
            self.sqs_client.delete_message(
                QueueUrl=queue_url, ReceiptHandle=receipt_handle
            )
            logger.debug(f"Deleted message from queue {queue_name}")
            return True

        except ClientError as e:
            logger.error(f"Failed to delete message from queue {queue_name}: {e}")
            return False
        except Exception as e:
            logger.error(
                f"Unexpected error deleting message from queue {queue_name}: {e}"
            )
            return False

    # =====================================================================
    # EVENT DEDUPLICATION
    # =====================================================================

    @staticmethod
    def generate_deduplication_id(
        event_type: str, booking_id: UUID, timestamp: datetime
    ) -> str:
        """
        Generate a deduplication ID for an event.

        Uses hash of (event_type + booking_id + timestamp_minute) to deduplicate
        events that happen within the same minute.

        Args:
            event_type: Type of event
            booking_id: Booking ID
            timestamp: Event timestamp

        Returns:
            str: Deduplication ID (SHA256 hash)
        """
        # Round timestamp to minute for deduplication window
        timestamp_minute = timestamp.replace(second=0, microsecond=0)

        # Create unique string
        unique_str = f"{event_type}:{booking_id}:{timestamp_minute.isoformat()}"

        # Generate hash
        dedup_id = hashlib.sha256(unique_str.encode()).hexdigest()

        return dedup_id


# Global messaging client instance
messaging_client = AWSMessagingClient()


# =====================================================================
# CONVENIENCE FUNCTIONS
# =====================================================================


def extract_roles_from_rooms(target_rooms: List[str]) -> List[str]:
    """
    Extract user roles from WebSocket room names for SNS filtering.

    Room patterns:
    - booking:{id}:customer → role=customer
    - booking:{id}:driver → role=driver
    - booking:{id}:all → role=all
    - driver:{id} → role=driver
    - customer:{id} → role=customer
    - admin:dashboard:* → role=admin
    - company:{id}:bookings → role=company
    - service_center:{id} → role=service_center

    Args:
        target_rooms: List of WebSocket room names

    Returns:
        List of roles (customer, driver, admin, company, service_center, all)
    """
    roles = set()

    for room in target_rooms:
        room_lower = room.lower()

        # Check for explicit role patterns
        if ":customer" in room_lower or room_lower.startswith("customer:"):
            roles.add("customer")
        if ":driver" in room_lower or room_lower.startswith("driver:"):
            roles.add("driver")
        if ":all" in room_lower:
            roles.add("all")
        if room_lower.startswith("admin:"):
            roles.add("admin")
        if room_lower.startswith("company:"):
            roles.add("company")
        if room_lower.startswith("service_center:"):
            roles.add("service_center")

    # If no specific roles found, mark as 'all' for broadcast
    if not roles:
        roles.add("all")

    return list(roles)


def publish_event_to_sns(
    event_type: str,
    event_data: Dict[str, Any],
    booking_id: Optional[UUID] = None,
) -> bool:
    """
    Publish an event to SNS topic for fan-out with role-based filtering.

    Args:
        event_type: Type of event (e.g., "dispatch.accepted")
        event_data: Event payload (should include 'target_rooms' for role extraction)
        booking_id: Optional booking ID for deduplication

    Returns:
        bool: True if publish successful
    """
    # Generate deduplication ID if booking_id provided
    dedup_id = None
    if booking_id:
        dedup_id = messaging_client.generate_deduplication_id(
            event_type, booking_id, datetime.now(timezone.utc)
        )

    # Add metadata to event
    message = {
        "event_type": event_type,
        "booking_id": str(booking_id) if booking_id else None,
        "event_data": event_data,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": "booking-engagement",
    }

    # Extract roles from target_rooms for SNS filtering
    target_rooms = event_data.get("target_rooms", [])
    roles = extract_roles_from_rooms(target_rooms)

    # Message attributes for SNS filtering
    attributes = {
        "event_type": event_type,
        "role": roles,  # Send as list for String.Array SNS filter policies
    }
    if booking_id:
        attributes["booking_id"] = str(booking_id)

    return messaging_client.publish_to_sns(
        topic_name=SNS_TOPIC_BOOKING_EVENTS,
        message=message,
        message_attributes=attributes,
        deduplication_id=dedup_id,
    )


def setup_event_queues_for_user(user_id: UUID, user_type: str) -> bool:
    """
    Setup SQS queues for a user and subscribe to SNS topic.

    Args:
        user_id: User ID (driver, customer, admin)
        user_type: Type of user (driver, customer, admin)

    Returns:
        bool: True if setup successful
    """
    # Legacy function - not used in role-based SQS architecture
    queue_prefix = settings.AWS_SNS_TOPIC_NAME or "hakim-booking-events"
    queue_name = f"{queue_prefix}-{user_type}-{user_id}"

    # Create queue
    queue_url = messaging_client.get_or_create_queue(queue_name)
    if not queue_url:
        return False

    # Subscribe to SNS topic with filter
    # Filter based on target_rooms in event data
    filter_policy = {
        "event_type": [{"exists": True}],  # Accept all event types
    }

    return messaging_client.subscribe_queue_to_topic(
        queue_name=queue_name,
        topic_name=SNS_TOPIC_BOOKING_EVENTS,
        filter_policy=filter_policy,
    )


def get_user_queue_name(user_id: UUID, user_type: str) -> str:
    """
    Get the queue name for a specific user.

    Args:
        user_id: User ID
        user_type: Type of user (driver, customer, admin)

    Returns:
        str: Queue name
    """
    # Legacy function - not used in role-based SQS architecture
    queue_prefix = settings.AWS_SNS_TOPIC_NAME or "hakim-booking-events"
    return f"{queue_prefix}-{user_type}-{user_id}"


def send_event_to_user_queue(
    user_id: UUID, user_type: str, event_data: Dict[str, Any]
) -> bool:
    """
    Send an event directly to a user's SQS queue.

    Args:
        user_id: User ID
        user_type: Type of user (driver, customer, admin)
        event_data: Event payload

    Returns:
        bool: True if send successful
    """
    queue_name = get_user_queue_name(user_id, user_type)

    return messaging_client.send_to_queue(
        queue_name=queue_name,
        message=event_data,
    )


def fetch_user_missed_events(
    user_id: UUID, user_type: str, max_count: int = 50
) -> List[Dict[str, Any]]:
    """
    Fetch missed events for a user from their SQS queue.

    Args:
        user_id: User ID
        user_type: Type of user (driver, customer, admin)
        max_count: Maximum number of events to fetch

    Returns:
        List of events with receipt handles
    """
    queue_name = get_user_queue_name(user_id, user_type)

    return messaging_client.receive_from_queue(
        queue_name=queue_name,
        max_messages=min(max_count, 10),  # SQS max is 10 per request
        wait_time=5,  # Short poll for API response
    )


def acknowledge_user_event(user_id: UUID, user_type: str, receipt_handle: str) -> bool:
    """
    Acknowledge (delete) an event from user's queue after processing.

    Args:
        user_id: User ID
        user_type: Type of user
        receipt_handle: Receipt handle from fetch_user_missed_events

    Returns:
        bool: True if acknowledgment successful
    """
    queue_name = get_user_queue_name(user_id, user_type)

    return messaging_client.delete_message(
        queue_name=queue_name, receipt_handle=receipt_handle
    )
