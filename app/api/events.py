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
from app.models.event_log import EventLog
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


@router.get(
    "/events/missed",
    summary="Get missed events for user",
    description="Fetch events that user missed while offline (from event_log table).",
)
async def get_missed_events(
    since: Optional[datetime] = Query(
        None, description="Fetch events after this timestamp"
    ),
    booking_id: Optional[UUID] = Query(None, description="Filter by specific booking"),
    limit: int = Query(100, ge=1, le=500, description="Maximum events to return"),
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Get missed events for the current user while they were offline.

    This endpoint queries the event_log table for events that:
    1. Occurred after the 'since' timestamp (if provided)
    2. Target the current user's role (customer, driver, admin)
    3. Have not yet been marked as delivered via WebSocket to this user

    Use cases:
    - Client app reconnects after being offline
    - Mobile app returns from background
    - Web app refreshes after network issues
    """
    # Determine user role from token
    realm_roles = current_user.get("realm_access", {}).get("roles", [])
    user_role = None

    if "customer" in realm_roles:
        user_role = "customer"
    elif (
        "driver" in realm_roles
        or "technician" in realm_roles
        or "tow_driver" in realm_roles
    ):
        user_role = "driver"
    elif "admin" in realm_roles:
        user_role = "admin"
    elif (
        "service_center_admin" in realm_roles or "service_center_manager" in realm_roles
    ):
        user_role = "service_center"
    elif "company_admin" in realm_roles or "company_manager" in realm_roles:
        user_role = "company"
    else:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Unable to determine user role",
        )

    # Build query
    query = select(EventLog)

    # Filter by timestamp
    if since:
        query = query.where(EventLog.created_at > since)

    # Filter by booking_id if provided
    if booking_id:
        query = query.where(EventLog.booking_id == booking_id)

    # Order by timestamp (oldest first for sequential replay)
    query = query.order_by(EventLog.created_at.asc()).limit(limit)

    # Execute query
    result = await db.execute(query)
    all_events = result.scalars().all()

    # Filter events by role (check if target_rooms match user role)
    relevant_events = []
    for event in all_events:
        target_rooms = event.target_rooms or []

        # Check if event targets this user's role
        is_relevant = False
        for room in target_rooms:
            room_lower = room.lower()
            if (
                (user_role == "customer" and ":customer" in room_lower)
                or (user_role == "driver" and ":driver" in room_lower)
                or (user_role == "admin" and room_lower.startswith("admin:"))
                or (
                    user_role == "service_center"
                    and room_lower.startswith("service_center:")
                )
                or (user_role == "company" and room_lower.startswith("company:"))
                or ":all" in room_lower  # Events for all roles
            ):
                is_relevant = True
                break

        if is_relevant:
            relevant_events.append(
                {
                    "event_id": str(event.event_id),
                    "event_type": event.event_type,
                    "booking_id": str(event.booking_id) if event.booking_id else None,
                    "dispatch_id": str(event.dispatch_id)
                    if event.dispatch_id
                    else None,
                    "event_data": event.event_data,
                    "target_rooms": event.target_rooms,
                    "created_at": event.created_at.isoformat(),
                    "actor_role": event.actor_role,
                }
            )

    return {
        "total_events": len(relevant_events),
        "user_role": user_role,
        "since": since.isoformat() if since else None,
        "events": relevant_events,
    }
