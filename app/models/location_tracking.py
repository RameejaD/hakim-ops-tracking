"""
Real-time location tracking model for driver tracking during service delivery.
"""

from datetime import datetime, timezone
from sqlalchemy import DateTime, Index, DECIMAL, Boolean
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column
from geoalchemy2 import Geometry
import uuid

from app.core.database import Base


class LocationUpdate(Base):
    """
    Real-time location tracking for drivers (both active and idle).
    Stores GPS coordinates with timestamps for live tracking and ETA calculation.

    - booking_id is NULL when driver is idle (between bookings)
    - booking_id is populated when driver is on active booking
    - Admin can see all driver locations for assignment decisions
    """

    __tablename__ = "location_updates"

    update_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        index=True,
    )
    booking_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        nullable=True,
        index=True,
        comment="Reference to active booking (null if driver is idle)",
    )
    driver_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        index=True,
        comment="Driver/technician ID",
    )
    location: Mapped[str] = mapped_column(
        Geometry(geometry_type="POINT", srid=4326),
        nullable=True,
        comment="GPS coordinates (latitude, longitude)",
    )
    latitude: Mapped[float] = mapped_column(
        DECIMAL(10, 8),
        nullable=False,
        comment="Latitude coordinate",
    )
    longitude: Mapped[float] = mapped_column(
        DECIMAL(11, 8),
        nullable=False,
        comment="Longitude coordinate",
    )
    accuracy: Mapped[float | None] = mapped_column(
        DECIMAL(8, 2),
        nullable=True,
        comment="Location accuracy in meters",
    )
    speed: Mapped[float | None] = mapped_column(
        DECIMAL(6, 2),
        nullable=True,
        comment="Speed in km/h",
    )
    heading: Mapped[float | None] = mapped_column(
        DECIMAL(5, 2),
        nullable=True,
        comment="Direction heading in degrees (0-360)",
    )
    distance_to_destination: Mapped[float | None] = mapped_column(
        DECIMAL(8, 2),
        nullable=True,
        comment="Calculated distance to destination in km",
    )
    eta_minutes: Mapped[int | None] = mapped_column(
        nullable=True,
        comment="Estimated time of arrival in minutes",
    )
    is_moving: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        comment="Whether vehicle is currently moving",
    )
    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        index=True,
        comment="Location update timestamp",
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        comment="Record creation timestamp",
    )

    __table_args__ = (
        Index("idx_location_updates_booking_timestamp", "booking_id", "timestamp"),
        Index("idx_location_updates_driver_timestamp", "driver_id", "timestamp"),
        Index("idx_location_updates_location", "location", postgresql_using="gist"),
    )

    def __repr__(self) -> str:
        return f"<LocationUpdate(update_id={self.update_id}, booking_id={self.booking_id}, driver_id={self.driver_id}, timestamp={self.timestamp})>"
