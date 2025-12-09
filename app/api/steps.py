"""
REST API endpoints for driver step management.
"""

import logging
from typing import Optional, List
from uuid import UUID
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.auth import get_current_user
from app.services.step_service import get_step_service
from app.models.driver_steps import ServiceType
from app.events import ActorRole

logger = logging.getLogger(__name__)

router = APIRouter()


# =============================================================================
# Request/Response Schemas
# =============================================================================


class InitializeStepsRequest(BaseModel):
    """Request to initialize steps for a booking."""

    booking_id: UUID = Field(..., description="Booking ID")
    service_type: str = Field(
        ..., description="Service type: general_repair, quick_service, emergency, tow"
    )
    driver_id: UUID = Field(..., description="Assigned driver/technician personnel ID")


class StepMetadataUpdate(BaseModel):
    """Metadata to update on a step."""

    images: Optional[List[str]] = Field(None, description="Image URLs")
    notes: Optional[str] = Field(None, description="Notes/comments")
    location: Optional[dict] = Field(None, description="Location data {lat, lng}")
    price_data: Optional[dict] = Field(None, description="Price-related data")
    custom_data: Optional[dict] = Field(None, description="Any custom metadata")


class UpdateStepRequest(BaseModel):
    """Request to update step status."""

    action: str = Field(..., description="Action: start, complete, skip")
    metadata: Optional[StepMetadataUpdate] = Field(None, description="Step metadata")
    reason: Optional[str] = Field(None, description="Reason (required for skip)")


class StepResponse(BaseModel):
    """Response schema for a single step."""

    step_id: UUID
    booking_id: UUID
    service_type: str
    step_name: str
    step_display_name: str
    step_order: int
    status: str
    started_at: Optional[datetime]
    completed_at: Optional[datetime]
    driver_id: UUID
    metadata: Optional[dict]
    requires_approval: bool = False
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True


class StepSummaryResponse(BaseModel):
    """Summary of all steps for a booking."""

    status: str
    total_steps: int
    completed_steps: int
    skipped_steps: int
    current_step: Optional[str]
    current_step_order: Optional[int]
    progress_percentage: float
    steps: List[dict]


# =============================================================================
# Helper Functions
# =============================================================================


def get_actor_role(user: dict) -> ActorRole:
    """Extract actor role from token payload."""
    realm_roles = user.get("realm_access", {}).get("roles", [])

    if "admin" in realm_roles or "hakim-admin" in realm_roles:
        return ActorRole.ADMIN
    if "driver" in realm_roles:
        return ActorRole.DRIVER
    if "technician" in realm_roles:
        return ActorRole.TECHNICIAN
    if "tow_driver" in realm_roles:
        return ActorRole.TOW_DRIVER

    return ActorRole.CUSTOMER


# =============================================================================
# Endpoints
# =============================================================================


@router.post(
    "/steps/initialize-drive",
    response_model=List[StepResponse],
    status_code=status.HTTP_201_CREATED,
    summary="Initialize all workflow steps when driver starts",
    description="Create all workflow steps when driver STARTS dispatch (not accept). The drive_to_location step is auto-started (IN_PROGRESS), while all other steps are set to PENDING. This shows customer 'van on the way' status.",
)
async def initialize_drive_step(
    request: InitializeStepsRequest,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """Initialize all workflow steps when driver starts dispatch. Returns all steps."""
    try:
        service_type = ServiceType(request.service_type)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid service type. Must be one of: {[t.value for t in list(ServiceType)]}",
        )

    service = get_step_service(db)

    try:
        steps = await service.initialize_drive_step(
            booking_id=request.booking_id,
            service_type=service_type,
            driver_id=request.driver_id,
        )

        return [
            StepResponse(
                step_id=s.step_id,
                booking_id=s.booking_id,
                service_type=s.service_type,
                step_name=s.step_name,
                step_display_name=s.step_display_name,
                step_order=s.step_order,
                status=s.status,
                started_at=s.started_at,
                completed_at=s.completed_at,
                driver_id=s.driver_id,
                metadata=s.step_data,
                requires_approval=s.step_data.get("requires_approval", False)
                if s.step_data
                else False,
                created_at=s.created_at,
                updated_at=s.updated_at,
            )
            for s in steps
        ]

    except Exception as e:
        logger.error(f"Error initializing steps: {e}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to initialize steps: {str(e)}",
        )


@router.post(
    "/steps/initialize",
    response_model=List[StepResponse],
    status_code=status.HTTP_201_CREATED,
    summary="Initialize workflow steps (legacy/fallback)",
    description="Create workflow steps if they don't exist. This is now a fallback endpoint since all steps are created when driver accepts dispatch. Skips any steps that already exist.",
)
async def initialize_steps(
    request: InitializeStepsRequest,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """Initialize workflow steps for a booking (legacy/fallback - steps should already exist from accept)."""
    try:
        service_type = ServiceType(request.service_type)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid service type. Must be one of: {[t.value for t in list(ServiceType)]}",
        )

    service = get_step_service(db)

    try:
        steps = await service.initialize_steps(
            booking_id=request.booking_id,
            service_type=service_type,
            driver_id=request.driver_id,
        )

        return [
            StepResponse(
                step_id=s.step_id,
                booking_id=s.booking_id,
                service_type=s.service_type,
                step_name=s.step_name,
                step_display_name=s.step_display_name,
                step_order=s.step_order,
                status=s.status,
                started_at=s.started_at,
                completed_at=s.completed_at,
                driver_id=s.driver_id,
                metadata=s.step_data,
                requires_approval=s.step_data.get("requires_approval", False)
                if s.step_data
                else False,
                created_at=s.created_at,
                updated_at=s.updated_at,
            )
            for s in steps
        ]

    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))


@router.get(
    "/bookings/{booking_id}/steps",
    response_model=List[StepResponse],
    summary="Get all steps for a booking",
    description="Retrieve all workflow steps for a booking in order.",
)
async def get_booking_steps(
    booking_id: UUID,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """Get all steps for a booking."""
    service = get_step_service(db)
    steps = await service.get_steps(booking_id)

    return [
        StepResponse(
            step_id=s.step_id,
            booking_id=s.booking_id,
            service_type=s.service_type,
            step_name=s.step_name,
            step_display_name=s.step_display_name,
            step_order=s.step_order,
            status=s.status,
            started_at=s.started_at,
            completed_at=s.completed_at,
            driver_id=s.driver_id,
            metadata=s.step_data,
            requires_approval=s.step_data.get("requires_approval", False)
            if s.step_data
            else False,
            created_at=s.created_at,
            updated_at=s.updated_at,
        )
        for s in steps
    ]


@router.get(
    "/bookings/{booking_id}/steps/summary",
    response_model=StepSummaryResponse,
    summary="Get step progress summary",
    description="Get a summary of step progress including current step and completion percentage.",
)
async def get_step_summary(
    booking_id: UUID,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """Get step progress summary."""
    service = get_step_service(db)
    summary = await service.get_step_summary(booking_id)
    return StepSummaryResponse(**summary)


@router.get(
    "/bookings/{booking_id}/steps/current",
    response_model=Optional[StepResponse],
    summary="Get current step",
    description="Get the current active step (in_progress or first pending).",
)
async def get_current_step(
    booking_id: UUID,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """Get current active step."""
    service = get_step_service(db)
    step = await service.get_current_step(booking_id)

    if not step:
        return None

    return StepResponse(
        step_id=step.step_id,
        booking_id=step.booking_id,
        service_type=step.service_type,
        step_name=step.step_name,
        step_display_name=step.step_display_name,
        step_order=step.step_order,
        status=step.status,
        started_at=step.started_at,
        completed_at=step.completed_at,
        driver_id=step.driver_id,
        metadata=step.step_data,
        requires_approval=step.step_data.get("requires_approval", False)
        if step.step_data
        else False,
        created_at=step.created_at,
        updated_at=step.updated_at,
    )


@router.patch(
    "/bookings/{booking_id}/steps/{step_id}",
    response_model=StepResponse,
    summary="Update step status",
    description="Start, complete, or skip a step. Publishes real-time events.",
)
async def update_step(
    booking_id: UUID,
    step_id: UUID,
    request: UpdateStepRequest,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """Update step status (start/complete/skip)."""
    service = get_step_service(db)
    actor_id = UUID(current_user.get("sub"))
    actor_role = get_actor_role(current_user)

    metadata = None
    if request.metadata:
        metadata = request.metadata.model_dump(exclude_none=True)

    try:
        if request.action == "start":
            step = await service.start_step(
                booking_id=booking_id,
                step_id=step_id,
                actor_id=actor_id,
                actor_role=actor_role,
                metadata=metadata,
            )
        elif request.action == "complete":
            step = await service.complete_step(
                booking_id=booking_id,
                step_id=step_id,
                actor_id=actor_id,
                actor_role=actor_role,
                metadata=metadata,
            )
        elif request.action == "skip":
            step = await service.skip_step(
                booking_id=booking_id,
                step_id=step_id,
                actor_id=actor_id,
                actor_role=actor_role,
                reason=request.reason,
            )
        else:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Invalid action. Must be one of: start, complete, skip",
            )

        return StepResponse(
            step_id=step.step_id,
            booking_id=step.booking_id,
            service_type=step.service_type,
            step_name=step.step_name,
            step_display_name=step.step_display_name,
            step_order=step.step_order,
            status=step.status,
            started_at=step.started_at,
            completed_at=step.completed_at,
            driver_id=step.driver_id,
            metadata=step.step_data,
            requires_approval=step.step_data.get("requires_approval", False)
            if step.step_data
            else False,
            created_at=step.created_at,
            updated_at=step.updated_at,
        )

    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))


@router.put(
    "/bookings/{booking_id}/steps/{step_id}/metadata",
    response_model=StepResponse,
    summary="Update step metadata",
    description="Add images, notes, or other data to a step without changing status.",
)
async def update_step_metadata(
    booking_id: UUID,
    step_id: UUID,
    metadata: StepMetadataUpdate,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """Update step metadata."""
    service = get_step_service(db)
    actor_id = UUID(current_user.get("sub"))
    actor_role = get_actor_role(current_user)

    try:
        step = await service.update_step_metadata(
            booking_id=booking_id,
            step_id=step_id,
            metadata=metadata.model_dump(exclude_none=True),
            actor_id=actor_id,
            actor_role=actor_role,
        )

        return StepResponse(
            step_id=step.step_id,
            booking_id=step.booking_id,
            service_type=step.service_type,
            step_name=step.step_name,
            step_display_name=step.step_display_name,
            step_order=step.step_order,
            status=step.status,
            started_at=step.started_at,
            completed_at=step.completed_at,
            driver_id=step.driver_id,
            metadata=step.step_data,
            requires_approval=step.step_data.get("requires_approval", False)
            if step.step_data
            else False,
            created_at=step.created_at,
            updated_at=step.updated_at,
        )

    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
