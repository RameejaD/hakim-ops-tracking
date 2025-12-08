"""
Location tracking service with ETA calculation.
"""

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, text
from decimal import Decimal
from uuid import UUID
from datetime import datetime
import math
import logging

from app.models.location_tracking import LocationUpdate
from app.schemas.location import (
    LocationUpdateCreate,
    LocationUpdateResponse,
    DriverLocationResponse,
)
from app.websocket.manager import get_websocket_manager

logger = logging.getLogger(__name__)


class LocationService:
    """
    Service for managing location tracking and ETA calculations.
    """

    def __init__(self, db: AsyncSession):
        self.db = db

    @staticmethod
    def calculate_distance(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
        """
        Calculate distance between two coordinates using Haversine formula.

        Args:
            lat1, lon1: First coordinate
            lat2, lon2: Second coordinate

        Returns:
            Distance in kilometers
        """
        R = 6371  # Earth's radius in kilometers

        # Convert to radians
        lat1_rad = math.radians(lat1)
        lat2_rad = math.radians(lat2)
        delta_lat = math.radians(lat2 - lat1)
        delta_lon = math.radians(lon2 - lon1)

        # Haversine formula
        a = (
            math.sin(delta_lat / 2) ** 2
            + math.cos(lat1_rad) * math.cos(lat2_rad) * math.sin(delta_lon / 2) ** 2
        )
        c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
        distance = R * c

        return round(distance, 2)

    @staticmethod
    def calculate_eta(distance_km: float, speed_kmh: float) -> int:
        """
        Calculate estimated time of arrival in minutes.

        Args:
            distance_km: Distance to destination in kilometers
            speed_kmh: Current speed in km/h

        Returns:
            ETA in minutes
        """
        if speed_kmh <= 0 or distance_km <= 0:
            # If not moving or no distance, return a default estimate
            # Assume average speed of 40 km/h for city driving
            return int((distance_km / 40) * 60) if distance_km > 0 else 0

        # Calculate time in hours, then convert to minutes
        time_hours = distance_km / speed_kmh
        eta_minutes = int(time_hours * 60)

        return eta_minutes

    async def get_booking_destination(
        self, booking_id: UUID
    ) -> tuple[float, float] | None:
        """
        Get destination coordinates for a booking from booking service.

        Args:
            booking_id: Booking UUID

        Returns:
            Tuple of (latitude, longitude) or None
        """
        try:
            # Query booking service for destination
            # In production, this would be an HTTP call to booking-engagement service
            # For now, query local database (assuming shared DB or use HTTP client)

            query = text("""
                SELECT
                    ST_Y(dropoff_location::geometry) as latitude,
                    ST_X(dropoff_location::geometry) as longitude
                FROM bookings
                WHERE id = :booking_id
            """)

            result = await self.db.execute(query, {"booking_id": str(booking_id)})
            row = result.fetchone()

            if row:
                return (float(row.latitude), float(row.longitude))
            return None

        except Exception as e:
            logger.error(f"Error fetching booking destination: {e}")
            return None

    async def create_location_update(
        self,
        location_data: LocationUpdateCreate,
    ) -> LocationUpdateResponse:
        """
        Create a new location update with ETA calculation.

        Args:
            location_data: Location update data

        Returns:
            Location update with calculated ETA
        """
        # Get destination coordinates
        destination = await self.get_booking_destination(location_data.booking_id)

        distance_km = None
        eta_minutes = None

        if destination:
            # Calculate distance to destination
            distance_km = self.calculate_distance(
                float(location_data.latitude),
                float(location_data.longitude),
                destination[0],
                destination[1],
            )

            # Calculate ETA if speed is available
            if location_data.speed and float(location_data.speed) > 0:
                eta_minutes = self.calculate_eta(
                    distance_km, float(location_data.speed)
                )
            else:
                # Use average city speed (40 km/h)
                eta_minutes = self.calculate_eta(distance_km, 40.0)

        # Create location update record
        location_update = LocationUpdate(
            booking_id=location_data.booking_id,
            driver_id=location_data.driver_id,
            latitude=location_data.latitude,
            longitude=location_data.longitude,
            accuracy=location_data.accuracy,
            speed=location_data.speed,
            heading=location_data.heading,
            distance_to_destination=Decimal(str(distance_km)) if distance_km else None,
            eta_minutes=eta_minutes,
            is_moving=location_data.is_moving,
            timestamp=datetime.utcnow(),
        )

        # Set the geometry point using raw SQL
        self.db.add(location_update)
        await self.db.flush()

        # Update the location field with PostGIS point
        await self.db.execute(
            text("""
                UPDATE location_updates
                SET location = ST_SetSRID(ST_MakePoint(:longitude, :latitude), 4326)
                WHERE update_id = :update_id
            """),
            {
                "longitude": float(location_data.longitude),
                "latitude": float(location_data.latitude),
                "update_id": str(location_update.update_id),
            },
        )

        await self.db.commit()
        await self.db.refresh(location_update)

        logger.info(
            f"Location update created: booking_id={location_data.booking_id}, "
            f"driver_id={location_data.driver_id}, distance={distance_km}km, eta={eta_minutes}min"
        )

        # Broadcast location update via WebSocket
        await self._broadcast_location_update(location_update, destination)

        return LocationUpdateResponse.model_validate(location_update)

    async def _broadcast_location_update(
        self,
        location_update: LocationUpdate,
        destination: tuple[float, float] | None,
    ) -> None:
        """
        Broadcast location update to WebSocket subscribers.

        Args:
            location_update: LocationUpdate model instance
            destination: Tuple of (latitude, longitude) for destination
        """
        try:
            ws_manager = get_websocket_manager()

            # Prepare location event payload
            event_payload = {
                "type": "location_update",
                "event_id": str(
                    location_update.update_id
                ),  # Use update_id as event_id for deduplication
                "data": {
                    "update_id": str(location_update.update_id),
                    "booking_id": str(location_update.booking_id),
                    "driver_id": str(location_update.driver_id),
                    "current_location": {
                        "latitude": float(location_update.latitude),
                        "longitude": float(location_update.longitude),
                    },
                    "destination": {
                        "latitude": destination[0] if destination else 0,
                        "longitude": destination[1] if destination else 0,
                    },
                    "distance_km": float(location_update.distance_to_destination)
                    if location_update.distance_to_destination
                    else None,
                    "eta_minutes": location_update.eta_minutes,
                    "speed_kmh": float(location_update.speed)
                    if location_update.speed
                    else None,
                    "heading": float(location_update.heading)
                    if location_update.heading
                    else None,
                    "accuracy": float(location_update.accuracy)
                    if location_update.accuracy
                    else None,
                    "is_moving": location_update.is_moving,
                    "timestamp": location_update.timestamp.isoformat(),
                },
                "timestamp": datetime.utcnow().isoformat(),
            }

            # Broadcast to booking-specific rooms with deduplication
            rooms = [
                f"booking:{location_update.booking_id}:all",  # All parties
                f"booking:{location_update.booking_id}:customer",  # Customer
                f"booking:{location_update.booking_id}:driver",  # Driver/technician
                "admin:dashboard:drivers",  # Admin dashboard for driver tracking
            ]

            sent_count = await ws_manager.send_event_to_rooms_with_deduplication(
                rooms=rooms, event=event_payload
            )

            logger.debug(
                f"Broadcast location update for booking {location_update.booking_id} "
                f"to {len(rooms)} rooms, reached {sent_count} connections"
            )

        except Exception as e:
            # Log error but don't fail the location update
            logger.error(f"Failed to broadcast location update: {e}", exc_info=True)

    async def get_latest_location(
        self,
        booking_id: UUID,
    ) -> DriverLocationResponse | None:
        """
        Get latest location for a booking with ETA.

        Args:
            booking_id: Booking UUID

        Returns:
            Latest driver location with ETA
        """
        # Get latest location update
        result = await self.db.execute(
            select(LocationUpdate)
            .where(LocationUpdate.booking_id == booking_id)
            .order_by(LocationUpdate.timestamp.desc())
            .limit(1)
        )

        latest = result.scalar_one_or_none()

        if not latest:
            return None

        # Get destination
        destination = await self.get_booking_destination(booking_id)

        return DriverLocationResponse(
            booking_id=booking_id,
            driver_id=latest.driver_id,
            current_location={
                "latitude": float(latest.latitude),
                "longitude": float(latest.longitude),
            },
            destination={
                "latitude": destination[0] if destination else 0,
                "longitude": destination[1] if destination else 0,
            },
            distance_km=latest.distance_to_destination,
            eta_minutes=latest.eta_minutes,
            speed_kmh=latest.speed,
            is_moving=latest.is_moving,
            last_update=latest.timestamp,
        )

    async def get_location_history(
        self,
        booking_id: UUID,
        limit: int = 50,
    ) -> list[LocationUpdateResponse]:
        """
        Get location history for a booking.

        Args:
            booking_id: Booking UUID
            limit: Maximum number of records to return

        Returns:
            List of location updates
        """
        result = await self.db.execute(
            select(LocationUpdate)
            .where(LocationUpdate.booking_id == booking_id)
            .order_by(LocationUpdate.timestamp.desc())
            .limit(limit)
        )

        updates = result.scalars().all()

        return [LocationUpdateResponse.model_validate(u) for u in updates]

    async def handle_websocket_location_update(
        self,
        conn_info,
        data: dict,
    ) -> None:
        """
        WebSocket handler for location updates from driver app.

        This provides a more efficient path for real-time location updates
        compared to REST API, reducing overhead and latency.

        Message format:
        {
            "type": "location_update",
            "data": {
                "booking_id": "uuid",
                "driver_id": "uuid",
                "latitude": 24.7136,
                "longitude": 46.6753,
                "accuracy": 10.5,
                "speed": 45.5,
                "heading": 180.0,
                "is_moving": true
            }
        }

        Args:
            conn_info: WebSocket connection information
            data: Location update data from WebSocket message
        """
        try:
            # Validate required fields
            required_fields = ["booking_id", "driver_id", "latitude", "longitude"]
            missing_fields = [f for f in required_fields if f not in data]

            if missing_fields:
                # Send error back to driver
                ws_manager = get_websocket_manager()
                await ws_manager.send_to_connection(
                    conn_info.connection_id,
                    {
                        "type": "location_update_error",
                        "error": f"Missing required fields: {', '.join(missing_fields)}",
                        "timestamp": datetime.utcnow().isoformat(),
                    },
                )
                return

            # Create schema object from WebSocket data
            location_data = LocationUpdateCreate(
                booking_id=UUID(data["booking_id"]),
                driver_id=UUID(data["driver_id"]),
                latitude=Decimal(str(data["latitude"])),
                longitude=Decimal(str(data["longitude"])),
                accuracy=Decimal(str(data.get("accuracy", 10.0))),
                speed=Decimal(str(data.get("speed", 0.0)))
                if data.get("speed") is not None
                else None,
                heading=Decimal(str(data.get("heading", 0.0)))
                if data.get("heading") is not None
                else None,
                is_moving=data.get("is_moving", True),
            )

            # Use the same create_location_update method (ensures identical behavior)
            result = await self.create_location_update(location_data)

            logger.info(
                f"✅ WebSocket location update successful: booking_id={data['booking_id']}, "
                f"driver_id={data['driver_id']}, distance={result.distance_to_destination}km, "
                f"eta={result.eta_minutes}min"
            )

            # Send success confirmation back to driver
            ws_manager = get_websocket_manager()
            await ws_manager.send_to_connection(
                conn_info.connection_id,
                {
                    "type": "location_update_ack",
                    "update_id": str(result.update_id),
                    "distance_km": float(result.distance_to_destination)
                    if result.distance_to_destination
                    else None,
                    "eta_minutes": result.eta_minutes,
                    "timestamp": result.timestamp.isoformat(),
                },
            )

        except ValueError as e:
            # Invalid UUID or Decimal conversion
            logger.error(f"Invalid data format in WebSocket location update: {e}")
            ws_manager = get_websocket_manager()
            await ws_manager.send_to_connection(
                conn_info.connection_id,
                {
                    "type": "location_update_error",
                    "error": f"Invalid data format: {str(e)}",
                    "timestamp": datetime.utcnow().isoformat(),
                },
            )
        except Exception as e:
            logger.error(f"WebSocket location update failed: {e}", exc_info=True)
            # Send error back to driver
            ws_manager = get_websocket_manager()
            await ws_manager.send_to_connection(
                conn_info.connection_id,
                {
                    "type": "location_update_error",
                    "error": "Failed to process location update",
                    "timestamp": datetime.utcnow().isoformat(),
                },
            )
