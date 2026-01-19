"""
REST API endpoints for approval request management.
"""

from typing import Optional, List
from uuid import UUID
from datetime import datetime
from decimal import Decimal

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.auth import get_current_user
from app.core.dependencies import get_user_language
from app.services.approval_service import get_approval_service
from app.models.approvals import ApprovalType

router = APIRouter()


# =============================================================================
# Request/Response Schemas
# =============================================================================


class CreateApprovalRequest(BaseModel):
    """Request to create an approval request."""

    booking_id: UUID = Field(..., description="Booking ID")
    approval_type: str = Field(
        ..., description="Type: price_declaration, additional_price, inspection_images"
    )
    step_id: Optional[UUID] = Field(None, description="Related driver step ID")
    original_price: Optional[Decimal] = Field(None, description="Original quoted price")
    new_price: Decimal = Field(..., description="New price requiring approval")
    reason: str = Field(..., min_length=1, description="Reason for price change")
    images: List[str] = Field(default=[], description="Supporting image URLs")
    is_blocking: bool = Field(
        default=True, description="Whether this blocks driver progress"
    )
    timeout_minutes: int = Field(
        default=30, ge=5, le=120, description="Minutes until expiry"
    )


class RespondToApprovalRequest(BaseModel):
    """Request to respond to an approval."""

    approved: bool = Field(..., description="Whether to approve the request")
    reason: Optional[str] = Field(None, description="Reason for rejection")
    final_price: Optional[Decimal] = Field(
        None, description="Final agreed price (if different)"
    )


class ApprovalResponse(BaseModel):
    """Response schema for an approval request."""

    approval_id: UUID
    booking_id: UUID
    step_id: Optional[UUID]
    approval_type: str
    status: str
    requested_by: UUID
    requested_data: dict
    responded_by: Optional[UUID]
    response_data: Optional[dict]
    is_blocking: bool
    timeout_minutes: int
    created_at: datetime
    responded_at: Optional[datetime]
    expires_at: datetime
    is_expired: bool = False

    class Config:
        from_attributes = True


class PendingApprovalsResponse(BaseModel):
    """Response for pending approvals list."""

    booking_id: UUID
    approvals: List[ApprovalResponse]
    has_blocking_approval: bool


# =============================================================================
# Endpoints
# =============================================================================


@router.post(
    "/approvals",
    response_model=ApprovalResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create approval request",
    description="Driver requests customer approval for price change. Sends real-time notification to customer.",
)
async def create_approval(
    request: CreateApprovalRequest,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
    user_lang: str = Depends(get_user_language),
):
    """Create a new approval request."""
    try:
        approval_type = ApprovalType(request.approval_type)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid approval type. Must be one of: {[t.value for t in list(ApprovalType)]}",
        )

    service = get_approval_service(db)
    requester_id = UUID(current_user.get("sub"))

    # Build requested data
    requested_data = {
        "original_price": str(request.original_price)
        if request.original_price
        else None,
        "new_price": str(request.new_price),
        "price_difference": str(
            request.new_price - (request.original_price or Decimal("0"))
        )
        if request.original_price
        else None,
        "reason": request.reason,
        "images": request.images,
    }

    try:
        approval = await service.create_approval_request(
            booking_id=request.booking_id,
            approval_type=approval_type,
            requested_by=requester_id,
            requested_data=requested_data,
            step_id=request.step_id,
            is_blocking=request.is_blocking,
            timeout_minutes=request.timeout_minutes,
        )

        return ApprovalResponse(
            approval_id=approval.approval_id,
            booking_id=approval.booking_id,
            step_id=approval.step_id,
            approval_type=approval.approval_type,
            status=approval.status,
            requested_by=approval.requested_by,
            requested_data=approval.requested_data,
            responded_by=approval.responded_by,
            response_data=approval.response_data,
            is_blocking=approval.is_blocking,
            timeout_minutes=approval.timeout_minutes,
            created_at=approval.created_at,
            responded_at=approval.responded_at,
            expires_at=approval.expires_at,
            is_expired=approval.is_expired,
        )

    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))


@router.post(
    "/approvals/{approval_id}/respond",
    response_model=ApprovalResponse,
    summary="Respond to approval request",
    description="Customer approves or rejects the approval request. Sends real-time notification to driver.",
)
async def respond_to_approval(
    approval_id: UUID,
    request: RespondToApprovalRequest,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
    user_lang: str = Depends(get_user_language),
):
    """Respond to an approval request."""
    service = get_approval_service(db)
    responder_id = UUID(current_user.get("sub"))

    response_data = {}
    if request.reason:
        response_data["reason"] = request.reason
    if request.final_price:
        response_data["final_price"] = str(request.final_price)

    try:
        approval = await service.respond_to_approval(
            approval_id=approval_id,
            approved=request.approved,
            responded_by=responder_id,
            response_data=response_data if response_data else None,
        )

        return ApprovalResponse(
            approval_id=approval.approval_id,
            booking_id=approval.booking_id,
            step_id=approval.step_id,
            approval_type=approval.approval_type,
            status=approval.status,
            requested_by=approval.requested_by,
            requested_data=approval.requested_data,
            responded_by=approval.responded_by,
            response_data=approval.response_data,
            is_blocking=approval.is_blocking,
            timeout_minutes=approval.timeout_minutes,
            created_at=approval.created_at,
            responded_at=approval.responded_at,
            expires_at=approval.expires_at,
            is_expired=approval.is_expired,
        )

    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))


@router.get(
    "/approvals/{approval_id}",
    response_model=ApprovalResponse,
    summary="Get approval request",
    description="Get details of a specific approval request.",
)
async def get_approval(
    approval_id: UUID,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
    user_lang: str = Depends(get_user_language),
):
    """Get approval request details."""
    service = get_approval_service(db)
    approval = await service.get_approval(approval_id)

    if not approval:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Approval request {approval_id} not found",
        )

    return ApprovalResponse(
        approval_id=approval.approval_id,
        booking_id=approval.booking_id,
        step_id=approval.step_id,
        approval_type=approval.approval_type,
        status=approval.status,
        requested_by=approval.requested_by,
        requested_data=approval.requested_data,
        responded_by=approval.responded_by,
        response_data=approval.response_data,
        is_blocking=approval.is_blocking,
        timeout_minutes=approval.timeout_minutes,
        created_at=approval.created_at,
        responded_at=approval.responded_at,
        expires_at=approval.expires_at,
        is_expired=approval.is_expired,
    )


@router.get(
    "/bookings/{booking_id}/approvals",
    response_model=PendingApprovalsResponse,
    summary="Get pending approvals for booking",
    description="Get all pending approval requests for a booking.",
)
async def get_pending_approvals(
    booking_id: UUID,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """Get pending approvals for a booking."""
    service = get_approval_service(db)
    approvals = await service.get_pending_approvals_for_booking(booking_id)
    has_blocking = await service.has_blocking_approval(booking_id)

    return PendingApprovalsResponse(
        booking_id=booking_id,
        approvals=[
            ApprovalResponse(
                approval_id=a.approval_id,
                booking_id=a.booking_id,
                step_id=a.step_id,
                approval_type=a.approval_type,
                status=a.status,
                requested_by=a.requested_by,
                requested_data=a.requested_data,
                responded_by=a.responded_by,
                response_data=a.response_data,
                is_blocking=a.is_blocking,
                timeout_minutes=a.timeout_minutes,
                created_at=a.created_at,
                responded_at=a.responded_at,
                expires_at=a.expires_at,
                is_expired=a.is_expired,
            )
            for a in approvals
        ],
        has_blocking_approval=has_blocking,
    )


@router.get(
    "/bookings/{booking_id}/approvals/history",
    response_model=List[ApprovalResponse],
    summary="Get approval history for booking",
    description="Get all approval requests (all statuses) for a booking.",
)
async def get_approval_history(
    booking_id: UUID,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """Get approval history for a booking."""
    service = get_approval_service(db)
    approvals = await service.get_approval_history(booking_id)

    return [
        ApprovalResponse(
            approval_id=a.approval_id,
            booking_id=a.booking_id,
            step_id=a.step_id,
            approval_type=a.approval_type,
            status=a.status,
            requested_by=a.requested_by,
            requested_data=a.requested_data,
            responded_by=a.responded_by,
            response_data=a.response_data,
            is_blocking=a.is_blocking,
            timeout_minutes=a.timeout_minutes,
            created_at=a.created_at,
            responded_at=a.responded_at,
            expires_at=a.expires_at,
            is_expired=a.is_expired,
        )
        for a in approvals
    ]


@router.delete(
    "/approvals/{approval_id}",
    response_model=ApprovalResponse,
    summary="Cancel approval request",
    description="Driver cancels their own pending approval request.",
)
async def cancel_approval(
    approval_id: UUID,
    reason: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
    user_lang: str = Depends(get_user_language),
):
    """Cancel a pending approval request."""
    service = get_approval_service(db)
    canceller_id = UUID(current_user.get("sub"))

    try:
        approval = await service.cancel_approval(
            approval_id=approval_id,
            cancelled_by=canceller_id,
            reason=reason,
        )

        return ApprovalResponse(
            approval_id=approval.approval_id,
            booking_id=approval.booking_id,
            step_id=approval.step_id,
            approval_type=approval.approval_type,
            status=approval.status,
            requested_by=approval.requested_by,
            requested_data=approval.requested_data,
            responded_by=approval.responded_by,
            response_data=approval.response_data,
            is_blocking=approval.is_blocking,
            timeout_minutes=approval.timeout_minutes,
            created_at=approval.created_at,
            responded_at=approval.responded_at,
            expires_at=approval.expires_at,
            is_expired=approval.is_expired,
        )

    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
