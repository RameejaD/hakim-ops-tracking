"""
REST API endpoints for event management and offline sync.
"""

from typing import Optional, List
from uuid import UUID
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, status, Query
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.auth import get_current_user
from app.models.events import BookingEvent
from app.events import EventType, ActorRole, publish_event, determine_target_rooms

router = APIRouter()


# =============================================================================
# Request/Response Schemas
# =============================================================================


class OfflineEventData(BaseModel):
    """A single event from offline queue."""

    event_type: str = Field(..., description="Event type")
    booking_id: UUID = Field(..., description="Booking ID")
    data: dict = Field(..., description="Event data payload")
    original_timestamp: datetime = Field(
        ..., description="When event originally occurred"
    )


class SyncEventsRequest(BaseModel):
    """Request to sync offline events."""

    events: List[OfflineEventData] = Field(
        ..., description="List of offline events to sync"
    )


class SyncEventResult(BaseModel):
    """Result for a single event sync."""

    event_type: str
    booking_id: UUID
    success: bool
    error: Optional[str] = None
    event_id: Optional[UUID] = None


class SyncEventsResponse(BaseModel):
    """Response from event sync."""

    total_events: int
    successful: int
    failed: int
    results: List[SyncEventResult]


class BookingEventResponse(BaseModel):
    """Response schema for a booking event."""

    event_id: UUID
    booking_id: UUID
    event_type: str
    event_data: dict
    actor_id: UUID
    actor_role: str
    synced_from_offline: bool
    original_timestamp: Optional[datetime]
    created_at: datetime

    class Config:
        from_attributes = True


# =============================================================================
# Endpoints
# =============================================================================


@router.post(
    "/events/sync",
    response_model=SyncEventsResponse,
    summary="Sync offline events",
    description="Bulk sync events that were queued offline on the driver app.",
)
async def sync_offline_events(
    request: SyncEventsRequest,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Sync offline events from driver app.

    When drivers lose connectivity, events are queued locally.
    This endpoint processes them in bulk when connectivity returns.
    """
    actor_id = UUID(current_user.get("sub"))

    # Determine actor role from token
    realm_roles = current_user.get("realm_access", {}).get("roles", [])
    if "driver" in realm_roles:
        actor_role = ActorRole.DRIVER
    elif "technician" in realm_roles:
        actor_role = ActorRole.TECHNICIAN
    elif "tow_driver" in realm_roles:
        actor_role = ActorRole.TOW_DRIVER
    else:
        actor_role = ActorRole.DRIVER  # Default for field personnel

    results = []
    successful = 0
    failed = 0

    # Sort events by timestamp to maintain order
    sorted_events = sorted(request.events, key=lambda e: e.original_timestamp)

    for event_data in sorted_events:
        try:
            # Validate event type
            try:
                event_type = EventType(event_data.event_type)
            except ValueError:
                results.append(
                    SyncEventResult(
                        event_type=event_data.event_type,
                        booking_id=event_data.booking_id,
                        success=False,
                        error=f"Unknown event type: {event_data.event_type}",
                    )
                )
                failed += 1
                continue

            # Determine target rooms
            target_rooms = await determine_target_rooms(
                event_data.booking_id,
                event_type,
                include_admin=True,
            )

            # Publish event (this also persists to DB)
            success = await publish_event(
                event_type=event_type,
                booking_id=event_data.booking_id,
                actor_id=actor_id,
                actor_role=actor_role,
                data=event_data.data,
                target_rooms=target_rooms,
                synced_from_offline=True,
                original_timestamp=event_data.original_timestamp,
            )

            if success:
                results.append(
                    SyncEventResult(
                        event_type=event_data.event_type,
                        booking_id=event_data.booking_id,
                        success=True,
                    )
                )
                successful += 1
            else:
                results.append(
                    SyncEventResult(
                        event_type=event_data.event_type,
                        booking_id=event_data.booking_id,
                        success=False,
                        error="Failed to publish event",
                    )
                )
                failed += 1

        except Exception as e:
            results.append(
                SyncEventResult(
                    event_type=event_data.event_type,
                    booking_id=event_data.booking_id,
                    success=False,
                    error=str(e),
                )
            )
            failed += 1

    return SyncEventsResponse(
        total_events=len(request.events),
        successful=successful,
        failed=failed,
        results=results,
    )


@router.get(
    "/bookings/{booking_id}/events",
    response_model=List[BookingEventResponse],
    summary="Get events for a booking",
    description="Get event history for a booking (audit trail).",
)
async def get_booking_events(
    booking_id: UUID,
    event_type: Optional[str] = Query(None, description="Filter by event type"),
    limit: int = Query(50, ge=1, le=200, description="Maximum events to return"),
    offset: int = Query(0, ge=0, description="Offset for pagination"),
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """Get event history for a booking."""
    query = select(BookingEvent).where(BookingEvent.booking_id == booking_id)

    if event_type:
        query = query.where(BookingEvent.event_type == event_type)

    query = query.order_by(BookingEvent.created_at.desc()).offset(offset).limit(limit)

    result = await db.execute(query)
    events = result.scalars().all()

    return [
        BookingEventResponse(
            event_id=e.event_id,
            booking_id=e.booking_id,
            event_type=e.event_type,
            event_data=e.event_data,
            actor_id=e.actor_id,
            actor_role=e.actor_role,
            synced_from_offline=e.synced_from_offline,
            original_timestamp=e.original_timestamp,
            created_at=e.created_at,
        )
        for e in events
    ]


@router.get(
    "/events/{event_id}",
    response_model=BookingEventResponse,
    summary="Get a specific event",
    description="Get details of a specific event by ID.",
)
async def get_event(
    event_id: UUID,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """Get a specific event."""
    result = await db.execute(
        select(BookingEvent).where(BookingEvent.event_id == event_id)
    )
    event = result.scalars().first()

    if not event:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Event {event_id} not found",
        )

    return BookingEventResponse(
        event_id=event.event_id,
        booking_id=event.booking_id,
        event_type=event.event_type,
        event_data=event.event_data,
        actor_id=event.actor_id,
        actor_role=event.actor_role,
        synced_from_offline=event.synced_from_offline,
        original_timestamp=event.original_timestamp,
        created_at=event.created_at,
    )
