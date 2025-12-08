"""
Background service for handling approval request timeouts.
"""

import asyncio
import logging
from datetime import datetime, timezone
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
from uuid import UUID

from app.models.approvals import ApprovalStatus
from app.core.database import AsyncSessionLocal
from app.websocket.manager import get_websocket_manager
from app.events.publisher import publish_event
from app.events.schemas import EventType, ActorRole

logger = logging.getLogger(__name__)


class ApprovalTimeoutService:
    """Service for managing approval request timeouts."""

    def __init__(self):
        self._running = False
        self._task: asyncio.Task | None = None
        self._check_interval = 30  # Check every 30 seconds

    async def start(self) -> None:
        """Start the timeout checker background task."""
        if self._running:
            logger.warning("Approval timeout service already running")
            return

        self._running = True
        self._task = asyncio.create_task(self._check_expired_approvals_loop())
        logger.info("Approval timeout service started")

    async def stop(self) -> None:
        """Stop the timeout checker background task."""
        if not self._running:
            return

        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

        logger.info("Approval timeout service stopped")

    async def _check_expired_approvals_loop(self) -> None:
        """Continuously check for expired approval requests."""
        while self._running:
            try:
                await self._check_and_expire_approvals()
            except Exception as e:
                logger.error(f"Error checking expired approvals: {e}", exc_info=True)

            # Wait before next check
            await asyncio.sleep(self._check_interval)

    async def _check_and_expire_approvals(self) -> None:
        """Check for expired approvals and mark them as expired."""
        # pyrefly: ignore  # bad-context-manager
        async with AsyncSessionLocal() as db:
            try:
                # Find all pending approvals that have expired
                query = text("""
                    SELECT approval_id, booking_id, approval_type, requested_by
                    FROM approval_requests
                    WHERE status = 'pending'
                      AND expires_at <= NOW()
                    FOR UPDATE SKIP LOCKED
                """)

                result = await db.execute(query)
                expired_approvals = result.fetchall()

                if not expired_approvals:
                    return

                logger.info(f"Found {len(expired_approvals)} expired approval requests")

                for approval in expired_approvals:
                    try:
                        await self._expire_approval(
                            db=db,
                            approval_id=approval.approval_id,
                            booking_id=approval.booking_id,
                            approval_type=approval.approval_type,
                            requested_by=approval.requested_by,
                        )
                    except Exception as e:
                        logger.error(
                            f"Failed to expire approval {approval.approval_id}: {e}",
                            exc_info=True,
                        )

                await db.commit()

            except Exception as e:
                await db.rollback()
                logger.error(f"Failed to check expired approvals: {e}", exc_info=True)

    async def _expire_approval(
        self,
        db: AsyncSession,
        approval_id: UUID,
        booking_id: UUID,
        approval_type: str,
        requested_by: UUID,
    ) -> None:
        """
        Mark an approval as expired and broadcast event.

        Args:
            db: Database session
            approval_id: Approval request ID
            booking_id: Booking ID
            approval_type: Type of approval
            requested_by: Driver who requested approval
        """
        # Update approval status to expired
        update_query = text("""
            UPDATE approval_requests
            SET status = 'expired',
                responded_at = NOW()
            WHERE approval_id = :approval_id
              AND status = 'pending'
        """)

        result = await db.execute(update_query, {"approval_id": str(approval_id)})

        if result.rowcount == 0:
            logger.warning(f"Approval {approval_id} was already processed")
            return

        logger.info(f"Expired approval request: {approval_id} for booking {booking_id}")

        # Broadcast expiry event via WebSocket
        try:
            ws_manager = get_websocket_manager()

            event_payload = {
                "type": "approval_expired",
                "event_id": str(approval_id),
                "data": {
                    "approval_id": str(approval_id),
                    "booking_id": str(booking_id),
                    "approval_type": approval_type,
                    "status": ApprovalStatus.EXPIRED.value,
                    "expired_at": datetime.now(timezone.utc).isoformat(),
                },
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }

            # Broadcast to booking rooms
            rooms = [
                f"booking:{booking_id}:all",
                f"booking:{booking_id}:customer",
                f"booking:{booking_id}:driver",
            ]

            await ws_manager.send_event_to_rooms_with_deduplication(
                rooms=rooms, event=event_payload
            )

            logger.debug(f"Broadcast approval expiry event for {approval_id}")

        except Exception as e:
            logger.error(
                f"Failed to broadcast approval expiry event: {e}", exc_info=True
            )

        # Publish expiry event to event bus
        try:
            await publish_event(
                event_type=EventType.APPROVAL_EXPIRED,
                booking_id=booking_id,
                actor_id=requested_by,  # The driver who requested the approval
                actor_role=ActorRole.SYSTEM,  # System triggered the expiry
                data={
                    "approval_id": str(approval_id),
                    "approval_type": approval_type,
                    "expired_at": datetime.now(timezone.utc).isoformat(),
                },
                target_rooms=[
                    f"booking:{booking_id}:all",
                    f"booking:{booking_id}:customer",
                    f"booking:{booking_id}:driver",
                ],
            )

            logger.debug(f"Published approval expiry event for {approval_id}")

        except Exception as e:
            logger.error(f"Failed to publish approval expiry event: {e}", exc_info=True)


# Global service instance
_timeout_service: ApprovalTimeoutService | None = None


def get_approval_timeout_service() -> ApprovalTimeoutService:
    """Get the global approval timeout service instance."""
    global _timeout_service
    if _timeout_service is None:
        _timeout_service = ApprovalTimeoutService()
    return _timeout_service
