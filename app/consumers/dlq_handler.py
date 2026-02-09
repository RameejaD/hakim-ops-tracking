"""
DLQ handler for driver reconnection events.

Marks drivers as UNREACHABLE when messages reach the Dead Letter Queue,
indicating that reconnection attempts have been exhausted.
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

logger = logging.getLogger(__name__)


class DLQHandler:
    """Handles messages that reach the Dead Letter Queue."""

    def __init__(self, dlq_url: str):
        self.dlq_url = dlq_url
        self.running = False
        self.session = aioboto3.Session()
        self.state_manager: Optional[RedisStateManager] = None
        self._error_logged = False
        # Extract region from queue URL
        self.region = self._extract_region_from_url(dlq_url)

    def _extract_region_from_url(self, url: str) -> str:
        """
        Extract AWS region from SQS queue URL.
        URL format: https://sqs.{region}.amazonaws.com/{account}/{queue}
        """
        try:
            if url and "sqs." in url and ".amazonaws.com" in url:
                # Extract region from URL: sqs.{region}.amazonaws.com
                parts = url.split("sqs.")[1].split(".amazonaws.com")[0]
                return parts
        except Exception as e:
            logger.warning(f"Failed to extract region from DLQ URL: {e}")
        # Fallback to config region
        return settings.AWS_SNS_REGION

    async def start(self):
        """Start monitoring DLQ."""
        self.running = True
        self.state_manager = await get_state_manager()

        # Extract queue name from URL
        queue_name = self.dlq_url.split("/")[-1] if self.dlq_url else "Unknown"

        logger.info(
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🚨 Starting Dead Letter Queue (DLQ) Handler\n"
            f"   Queue Name: {queue_name}\n"
            f"   Queue URL: {self.dlq_url}\n"
            f"   Region: {self.region}\n"
            f"   Poll Interval: 60 seconds\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
        )

        async with self.session.client(
            "sqs",
            region_name=self.region,
        ) as sqs_client:
            while self.running:
                try:
                    await self._poll_dlq(sqs_client)
                    await asyncio.sleep(60)  # Check DLQ every minute
                except Exception as e:
                    logger.error(f"Error in DLQ handler: {e}", exc_info=True)
                    await asyncio.sleep(60)

    async def stop(self):
        """Stop monitoring DLQ."""
        self.running = False

    async def _poll_dlq(self, sqs_client):
        """Poll messages from DLQ."""
        try:
            response = await sqs_client.receive_message(
                QueueUrl=self.dlq_url,
                MaxNumberOfMessages=10,
                WaitTimeSeconds=0,
                VisibilityTimeout=300,  # 5 minutes to process
            )

            messages = response.get("Messages", [])
            if not messages:
                return

            logger.warning(f"🚨 Found {len(messages)} messages in DLQ")

            for msg in messages:
                await self._process_dlq_message(sqs_client, msg)

        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            error_message = e.response.get("Error", {}).get("Message", str(e))
            queue_name = self.dlq_url.split("/")[-1] if self.dlq_url else "Unknown"

            if not self._error_logged:
                logger.error(
                    f"\n{'=' * 80}\n"
                    f"❌ DLQ HANDLER ERROR - ACTION REQUIRED FOR DEVOPS\n"
                    f"{'=' * 80}\n"
                    f"Queue Type:    Dead Letter Queue (DLQ)\n"
                    f"Queue Name:    {queue_name}\n"
                    f"Queue URL:     {self.dlq_url}\n"
                    f"Error Code:    {error_code}\n"
                    f"Error Message: {error_message}\n"
                    f"Region:        {self.region}\n"
                    f"\n"
                    f"🔧 TROUBLESHOOTING:\n"
                    f"{'─' * 80}\n"
                    f"1. Verify DLQ exists in AWS SQS Console (region: {self.region})\n"
                    f"2. Check IAM permissions: sqs:ReceiveMessage, sqs:DeleteMessage\n"
                    f"3. Verify environment variable: AWS_SQS_DLQ_URL={self.dlq_url}\n"
                    f"\n"
                    f"📝 This error will only be logged once.\n"
                    f"{'=' * 80}\n"
                )
                self._error_logged = True

    async def _process_dlq_message(self, sqs_client, message: Dict[str, Any]):
        """Process a DLQ message."""
        receipt_handle = message["ReceiptHandle"]

        try:
            body = json.loads(message.get("Body", "{}"))

            if "Message" in body:
                event_data = json.loads(body["Message"])
            else:
                event_data = body.get("event_data", body)

            driver_id_str = event_data.get("driver_id")
            if not driver_id_str:
                logger.error("Missing driver_id in DLQ message")
                await sqs_client.delete_message(
                    QueueUrl=self.dlq_url, ReceiptHandle=receipt_handle
                )
                return

            driver_id = UUID(driver_id_str)

            # Mark driver as unreachable
            await self.state_manager.mark_driver_unreachable(driver_id)

            # TODO: Trigger alert/notification
            logger.error(
                f"🚨 Driver {driver_id} marked as UNREACHABLE - "
                f"reconnection attempts exhausted"
            )

            # Delete from DLQ after processing
            await sqs_client.delete_message(
                QueueUrl=self.dlq_url, ReceiptHandle=receipt_handle
            )

        except Exception as e:
            logger.error(f"Error processing DLQ message: {e}", exc_info=True)


# Global DLQ handler instance
_dlq_handler: Optional[DLQHandler] = None


async def start_dlq_handler(dlq_url: str) -> None:
    """Start the DLQ handler."""
    global _dlq_handler

    if _dlq_handler and _dlq_handler.running:
        logger.warning("DLQ handler already running")
        return

    _dlq_handler = DLQHandler(dlq_url)
    asyncio.create_task(_dlq_handler.start())
    logger.info("DLQ handler started")


async def stop_dlq_handler() -> None:
    """Stop the DLQ handler."""
    global _dlq_handler
    if _dlq_handler:
        await _dlq_handler.stop()
        _dlq_handler = None
