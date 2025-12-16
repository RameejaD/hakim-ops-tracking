"""
Pydantic schemas for location tracking.
"""

from pydantic import BaseModel, Field
from decimal import Decimal
from uuid import UUID
from datetime import datetime
from typing import Optional


class LocationUpdateCreate(BaseModel):
    """Request to create a location update."""

    booking_id: Optional[UUID] = None  # Optional - server will lookup if not provided
    driver_id: UUID
    latitude: Decimal = Field(..., ge=-90, le=90, description="Latitude (-90 to 90)")
    longitude: Decimal = Field(
        ..., ge=-180, le=180, description="Longitude (-180 to 180)"
    )
    accuracy: Optional[Decimal] = Field(
        None, ge=0, description="Location accuracy in meters"
    )
    speed: Optional[Decimal] = Field(None, ge=0, description="Speed in km/h")
    heading: Optional[Decimal] = Field(
        None, ge=0, le=360, description="Heading in degrees (0-360)"
    )
    is_moving: bool = Field(default=True, description="Whether vehicle is moving")


class LocationUpdateResponse(BaseModel):
    """Location update response with ETA calculation."""

    update_id: UUID
    booking_id: Optional[UUID] = None  # Null if driver is idle
    driver_id: UUID
    latitude: Decimal
    longitude: Decimal
    accuracy: Optional[Decimal] = None
    speed: Optional[Decimal] = None
    heading: Optional[Decimal] = None
    distance_to_destination: Optional[Decimal] = None
    eta_minutes: Optional[int] = None
    is_moving: bool
    timestamp: datetime
    created_at: datetime

    class Config:
        from_attributes = True


class DriverLocationResponse(BaseModel):
    """Latest driver location for a booking."""

    booking_id: Optional[UUID] = None  # Null if driver is idle
    driver_id: UUID
    current_location: dict  # {"latitude": float, "longitude": float}
    destination: dict  # {"latitude": float, "longitude": float}
    distance_km: Optional[Decimal] = None
    eta_minutes: Optional[int] = None
    speed_kmh: Optional[Decimal] = None
    is_moving: bool
    last_update: datetime
