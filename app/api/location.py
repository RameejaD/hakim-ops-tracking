"""
Location tracking API endpoints.
"""

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
from uuid import UUID
from typing import List

from app.core.database import get_db
from app.services.location_service import LocationService
from app.core.dependencies import get_user_language
from app.core.translation_utils import raise_translated_error
from app.schemas.location import (
    LocationUpdateCreate,
    LocationUpdateResponse,
    DriverLocationResponse,
)

router = APIRouter(prefix="/location")


def get_location_service(db: AsyncSession = Depends(get_db)) -> LocationService:
    """Dependency to get location service instance."""
    return LocationService(db)


@router.post(
    "/update",
    response_model=LocationUpdateResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create location update",
    description="Create a new GPS location update with automatic ETA calculation",
)
async def create_location_update(
    location_data: LocationUpdateCreate,
    service: LocationService = Depends(get_location_service),
    user_lang: str = Depends(get_user_language),
) -> LocationUpdateResponse:
    """
    Create a new location update with ETA calculation.

    - Calculates distance to destination using Haversine formula
    - Estimates arrival time based on current speed
    - Stores GPS coordinates with PostGIS POINT geometry
    """
    try:
        return await service.create_location_update(location_data)
    except Exception:
        await raise_translated_error(
            "OPS_E003", user_lang, status.HTTP_500_INTERNAL_SERVER_ERROR
        )
        raise  # Unreachable, but satisfies type checker


@router.get(
    "/{booking_id}/latest",
    response_model=DriverLocationResponse,
    summary="Get latest driver location",
    description="Get the most recent location update for a booking with ETA",
)
async def get_latest_location(
    booking_id: UUID,
    service: LocationService = Depends(get_location_service),
    user_lang: str = Depends(get_user_language),
) -> DriverLocationResponse:
    """
    Get latest driver location for a booking.

    Returns:
    - Current GPS coordinates
    - Destination coordinates
    - Distance to destination
    - Estimated time of arrival
    - Current speed and movement status
    """
    location = await service.get_latest_location(booking_id)

    if not location:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No location updates found for booking {booking_id}",
        )

    return location


@router.get(
    "/{booking_id}/history",
    response_model=List[LocationUpdateResponse],
    summary="Get location history",
    description="Get GPS trail for a booking with configurable limit",
)
async def get_location_history(
    booking_id: UUID,
    limit: int = 50,
    service: LocationService = Depends(get_location_service),
    user_lang: str = Depends(get_user_language),
) -> List[LocationUpdateResponse]:
    """
    Get location history for a booking.

    Parameters:
    - booking_id: Booking UUID
    - limit: Maximum number of records (default: 50, max: 500)

    Returns list of location updates ordered by timestamp (most recent first).
    """
    if limit > 500:
        await raise_translated_error("OPS_E005", user_lang, status.HTTP_400_BAD_REQUEST)

    return await service.get_location_history(booking_id, limit)
