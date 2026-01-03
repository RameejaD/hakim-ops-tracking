"""
Approval service for managing blocking approval workflows.
"""

import logging
from datetime import datetime, timedelta, timezone
from typing import Optional
from uuid import UUID

from sqlalchemy import select, and_
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.approvals import (
    ApprovalRequest,
    ApprovalType,
    ApprovalStatus,
)
from app.events import (
    EventType,
    ActorRole,
    publish_event,
    determine_target_rooms,
)

logger = logging.getLogger(__name__)


class ApprovalService:
    """
    Service for managing approval requests.

    Handles:
    - Creating approval requests (price declarations, additional prices)
    - Processing approval responses
    - Timeout handling for expired approvals
    - Event publishing for real-time updates
    """

    def __init__(self, db: AsyncSession):
        self.db = db

    async def create_approval_request(
        self,
        booking_id: UUID,
        approval_type: ApprovalType,
        requested_by: UUID,
        requested_data: dict,
        step_id: Optional[UUID] = None,
        is_blocking: bool = True,
        timeout_minutes: int = 30,
    ) -> ApprovalRequest:
        """
        Create a new approval request.

        Args:
            booking_id: The booking ID
            approval_type: Type of approval (price_declaration, additional_price)
            requested_by: Driver/technician requesting approval
            requested_data: Data for approval (prices, images, reason)
            step_id: Optional driver step ID that triggered this
            is_blocking: Whether this blocks driver progress
            timeout_minutes: Minutes until expiry

        Returns:
            Created ApprovalRequest
        """
        # Check for existing pending approval of same type
        existing = await self.db.execute(
            select(ApprovalRequest).where(
                and_(
                    ApprovalRequest.booking_id == booking_id,
                    ApprovalRequest.approval_type == approval_type.value,
                    ApprovalRequest.status == ApprovalStatus.PENDING.value,
                )
            )
        )
        if existing.scalars().first():
            raise ValueError(
                f"Pending {approval_type.value} approval already exists for this booking"
            )

        # Calculate expiry
        expires_at = datetime.now(timezone.utc) + timedelta(minutes=timeout_minutes)

        # Create approval request
        approval = ApprovalRequest(
            booking_id=booking_id,
            step_id=step_id,
            approval_type=approval_type.value,
            status=ApprovalStatus.PENDING.value,
            requested_by=requested_by,
            requested_data=requested_data,
            is_blocking=is_blocking,
            timeout_minutes=timeout_minutes,
            expires_at=expires_at,
        )

        self.db.add(approval)
        await self.db.commit()
        await self.db.refresh(approval)

        # Publish event to customer
        await self._publish_approval_requested_event(approval)

        logger.info(
            f"Created {approval_type.value} approval request for booking {booking_id}"
        )
        return approval

    async def respond_to_approval(
        self,
        approval_id: UUID,
        approved: bool,
        responded_by: UUID,
        response_data: Optional[dict] = None,
    ) -> ApprovalRequest:
        """
        Process a response to an approval request.

        Args:
            approval_id: The approval request ID
            approved: Whether the request was approved
            responded_by: Customer/admin who responded
            response_data: Optional response data (reason, final price)

        Returns:
            Updated ApprovalRequest
        """
        approval = await self._get_approval(approval_id)

        # Validate status
        if approval.status != ApprovalStatus.PENDING.value:
            raise ValueError(f"Cannot respond to approval in status: {approval.status}")

        # Check expiry
        if approval.is_expired:
            approval.status = ApprovalStatus.EXPIRED.value
            await self.db.commit()
            raise ValueError("Approval request has expired")

        # Update approval
        approval.status = (
            ApprovalStatus.APPROVED.value if approved else ApprovalStatus.REJECTED.value
        )
        approval.responded_by = responded_by
        approval.response_data = response_data or {}
        approval.responded_at = datetime.now(timezone.utc)

        await self.db.commit()
        await self.db.refresh(approval)

        # Publish response event to driver
        await self._publish_approval_response_event(approval, approved)

        logger.info(
            f"Approval {approval_id} {'approved' if approved else 'rejected'} "
            f"for booking {approval.booking_id}"
        )
        return approval

    async def get_approval(self, approval_id: UUID) -> Optional[ApprovalRequest]:
        """Get an approval request by ID."""
        result = await self.db.execute(
            select(ApprovalRequest).where(ApprovalRequest.approval_id == approval_id)
        )
        return result.scalars().first()

    async def get_pending_approvals_for_booking(
        self,
        booking_id: UUID,
    ) -> list[ApprovalRequest]:
        """Get all pending approval requests for a booking."""
        result = await self.db.execute(
            select(ApprovalRequest)
            .where(
                and_(
                    ApprovalRequest.booking_id == booking_id,
                    ApprovalRequest.status == ApprovalStatus.PENDING.value,
                )
            )
            .order_by(ApprovalRequest.created_at)
        )
        return list(result.scalars().all())

    async def get_approval_history(self, booking_id: UUID) -> list[ApprovalRequest]:
        """Get all approval requests for a booking (all statuses)."""
        result = await self.db.execute(
            select(ApprovalRequest)
            .where(ApprovalRequest.booking_id == booking_id)
            .order_by(ApprovalRequest.created_at.desc())
        )
        return list(result.scalars().all())

    async def expire_stale_approvals(self) -> int:
        """
        Mark expired approvals as expired.

        Should be called periodically by a background task.

        Returns:
            Number of approvals marked as expired
        """
        now = datetime.now(timezone.utc)

        result = await self.db.execute(
            select(ApprovalRequest).where(
                and_(
                    ApprovalRequest.status == ApprovalStatus.PENDING.value,
                    ApprovalRequest.expires_at < now,
                )
            )
        )

        expired_approvals = list(result.scalars().all())

        for approval in expired_approvals:
            approval.status = ApprovalStatus.EXPIRED.value

            # Publish expiry event
            await self._publish_approval_response_event(
                approval,
                approved=False,
                expired=True,
            )

        await self.db.commit()

        if expired_approvals:
            logger.info(f"Marked {len(expired_approvals)} approvals as expired")

        return len(expired_approvals)

    async def has_blocking_approval(self, booking_id: UUID) -> bool:
        """
        Check if booking has any blocking pending approvals.

        Used by step service to prevent step completion.
        """
        result = await self.db.execute(
            select(ApprovalRequest).where(
                and_(
                    ApprovalRequest.booking_id == booking_id,
                    ApprovalRequest.status == ApprovalStatus.PENDING.value,
                    ApprovalRequest.is_blocking,
                )
            )
        )
        return result.scalars().first() is not None

    async def cancel_approval(
        self,
        approval_id: UUID,
        cancelled_by: UUID,
        reason: Optional[str] = None,
    ) -> ApprovalRequest:
        """
        Cancel a pending approval request.

        Used when driver wants to withdraw their approval request.
        """
        approval = await self._get_approval(approval_id)

        if approval.status != ApprovalStatus.PENDING.value:
            raise ValueError(f"Cannot cancel approval in status: {approval.status}")

        # Verify canceller is the requester
        if approval.requested_by != cancelled_by:
            raise ValueError("Only the requester can cancel an approval request")

        approval.status = ApprovalStatus.REJECTED.value
        approval.response_data = {"cancelled": True, "reason": reason}
        approval.responded_at = datetime.now(timezone.utc)

        await self.db.commit()
        await self.db.refresh(approval)

        logger.info(f"Approval {approval_id} cancelled by requester")
        return approval

    async def _get_approval(self, approval_id: UUID) -> ApprovalRequest:
        """Get approval with validation."""
        result = await self.db.execute(
            select(ApprovalRequest).where(ApprovalRequest.approval_id == approval_id)
        )
        approval = result.scalars().first()

        if not approval:
            raise ValueError(f"Approval request {approval_id} not found")

        return approval

    async def _publish_approval_requested_event(
        self,
        approval: ApprovalRequest,
    ) -> None:
        """Publish approval.price_requested event to customer."""
        # Fetch company_id for B2B bookings
        company_id = await self._get_booking_company_id(approval.booking_id)

        target_rooms = await determine_target_rooms(
            approval.booking_id,
            EventType.APPROVAL_PRICE_REQUESTED,
            include_admin=True,
            company_id=company_id,
        )

        requested_data = approval.requested_data or {}

        await publish_event(
            event_type=EventType.APPROVAL_PRICE_REQUESTED,
            booking_id=approval.booking_id,
            actor_id=approval.requested_by,
            actor_role=ActorRole.DRIVER,
            data={
                "approval_id": approval.approval_id,
                "step_id": approval.step_id,
                "approval_type": approval.approval_type,
                "original_price": requested_data.get("original_price"),
                "new_price": requested_data.get("new_price"),
                "price_difference": requested_data.get("price_difference"),
                "reason": requested_data.get("reason", ""),
                "images": requested_data.get("images", []),
                "requested_by": approval.requested_by,
                "timeout_minutes": approval.timeout_minutes,
                "expires_at": approval.expires_at,
            },
            target_rooms=target_rooms,
        )

    async def _publish_approval_response_event(
        self,
        approval: ApprovalRequest,
        approved: bool,
        expired: bool = False,
    ) -> None:
        """Publish approval.price_response event to driver."""
        # Fetch company_id for B2B bookings
        company_id = await self._get_booking_company_id(approval.booking_id)

        target_rooms = await determine_target_rooms(
            approval.booking_id,
            EventType.APPROVAL_PRICE_RESPONSE,
            include_admin=True,
            company_id=company_id,
        )

        response_data = approval.response_data or {}
        requested_data = approval.requested_data or {}

        # Determine actor based on whether it expired or was responded to
        if expired:
            actor_id = approval.requested_by  # System action on behalf of requester
            actor_role = ActorRole.SYSTEM
        else:
            actor_id = approval.responded_by or approval.requested_by
            actor_role = ActorRole.CUSTOMER

        await publish_event(
            event_type=EventType.APPROVAL_PRICE_RESPONSE,
            booking_id=approval.booking_id,
            actor_id=actor_id,
            actor_role=actor_role,
            data={
                "approval_id": approval.approval_id,
                "step_id": approval.step_id,
                "approved": approved,
                "expired": expired,
                "responded_by": approval.responded_by,
                "response_reason": response_data.get("reason"),
                "final_price": response_data.get("final_price")
                or requested_data.get("new_price"),
            },
            target_rooms=target_rooms,
        )

    async def _get_booking_company_id(self, booking_id: UUID) -> Optional[UUID]:
        """Fetch company_id from booking-engagement service."""
        try:
            import httpx
            from app.core.config import BOOKING_ENGAGEMENT_BASE_URL

            url = f"{BOOKING_ENGAGEMENT_BASE_URL}/bookings/{booking_id}/company-id"

            async with httpx.AsyncClient(timeout=5.0) as client:
                response = await client.get(url)

                if response.status_code == 200:
                    response_data = response.json()
                    # Handle nested response structure {"data": {"company_id": "..."}}
                    data = response_data.get("data", response_data)
                    company_id_str = data.get("company_id")

                    if company_id_str and company_id_str != "None":
                        company_id = UUID(company_id_str)
                        return company_id
                    else:
                        return None
                else:
                    return None
        except Exception as e:
            logger.warning(f"Failed to fetch company_id for booking {booking_id}: {e}")
            return None


# Global service factory
def get_approval_service(db: AsyncSession) -> ApprovalService:
    """Get an approval service instance."""
    return ApprovalService(db)
