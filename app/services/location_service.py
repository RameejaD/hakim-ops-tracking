"""
Location tracking service with ETA calculation.
"""

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, text
from decimal import Decimal
from uuid import UUID
from datetime import datetime, timezone
from typing import Any
import math
import logging
from pydantic import ValidationError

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

    async def get_driver_active_booking(self, driver_id: UUID) -> UUID | None:
        """
        Get driver's current active booking, if any.

        Queries the dispatches table to find if driver has an active booking.

        Args:
            driver_id: Driver's personnel UUID

        Returns:
            Booking UUID if driver is on active booking, None if idle
        """
        try:
            query = text("""
                SELECT booking_id
                FROM dispatches
                WHERE personnel_id = :driver_id
                AND status IN ('assigned', 'in_progress', 'accepted')
                ORDER BY updated_at DESC
                LIMIT 1
            """)

            result = await self.db.execute(query, {"driver_id": str(driver_id)})
            row = result.fetchone()

            if row:
                logger.info(
                    f"Found active booking {row.booking_id} for driver {driver_id}"
                )
                return UUID(row.booking_id)

            logger.info(f"Driver {driver_id} is idle (no active booking)")
            return None

        except Exception as e:
            logger.error(f"Error fetching driver active booking: {e}")
            return None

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

        If booking_id is not provided, will lookup driver's active booking.
        Allows drivers to send location updates even when idle.

        Args:
            location_data: Location update data

        Returns:
            Location update with calculated ETA (only if on active booking)
        """
        # Lookup active booking if not provided
        booking_id = location_data.booking_id
        if not booking_id:
            booking_id = await self.get_driver_active_booking(location_data.driver_id)
            logger.info(
                f"Driver {location_data.driver_id} active booking lookup: "
                f"{'found ' + str(booking_id) if booking_id else 'idle (no active booking)'}"
            )

        # Get destination coordinates only if on active booking
        destination = None
        distance_km = None
        eta_minutes = None

        if booking_id:
            destination = await self.get_booking_destination(booking_id)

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

        # ============================================================================
        # COMMENTED OUT: Save to LocationUpdate table (can be re-enabled in future)
        # ============================================================================
        # # Create location update record
        # location_update = LocationUpdate(
        #     booking_id=booking_id,  # Null if driver is idle
        #     driver_id=location_data.driver_id,
        #     latitude=location_data.latitude,
        #     longitude=location_data.longitude,
        #     accuracy=location_data.accuracy,
        #     speed=location_data.speed,
        #     heading=location_data.heading,
        #     distance_to_destination=Decimal(str(distance_km)) if distance_km else None,
        #     eta_minutes=eta_minutes,
        #     is_moving=location_data.is_moving,
        #     timestamp=datetime.now(timezone.utc),
        # )
        #
        # # Set the geometry point using raw SQL
        # self.db.add(location_update)
        # await self.db.flush()
        #
        # # Update the location field with PostGIS point
        # await self.db.execute(
        #     text("""
        #         UPDATE location_updates
        #         SET location = ST_SetSRID(ST_MakePoint(:longitude, :latitude), 4326)
        #         WHERE update_id = :update_id
        #     """),
        #     {
        #         "longitude": float(location_data.longitude),
        #         "latitude": float(location_data.latitude),
        #         "update_id": str(location_update.update_id),
        #     },
        # )
        #
        # await self.db.commit()
        # await self.db.refresh(location_update)

        # Create a mock location_update object for broadcast (without saving to DB)
        from uuid import uuid4

        now = datetime.now(timezone.utc)
        location_update = type(
            "LocationUpdate",
            (),
            {
                "update_id": uuid4(),
                "booking_id": booking_id,
                "driver_id": location_data.driver_id,
                "latitude": location_data.latitude,
                "longitude": location_data.longitude,
                "accuracy": location_data.accuracy,
                "speed": location_data.speed,
                "heading": location_data.heading,
                "distance_to_destination": Decimal(str(distance_km))
                if distance_km
                else None,
                "eta_minutes": eta_minutes,
                "is_moving": location_data.is_moving,
                "timestamp": now,
                "created_at": now,
            },
        )()

        # Update Personnel last_location (with throttling)
        should_update = await self._should_update_personnel_location(
            driver_id=location_data.driver_id,
            current_lat=location_data.latitude,
            current_lon=location_data.longitude,
        )

        if should_update:
            await self._update_personnel_last_location(
                driver_id=location_data.driver_id,
                latitude=location_data.latitude,
                longitude=location_data.longitude,
            )

        logger.info(
            f"Location update processed: booking_id={booking_id}, "
            f"driver_id={location_data.driver_id}, distance={distance_km}km, eta={eta_minutes}min, "
            f"personnel_updated={should_update}"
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
                    "booking_id": str(location_update.booking_id)
                    if location_update.booking_id
                    else None,
                    "driver_id": str(location_update.driver_id),
                    "current_location": {
                        "latitude": float(location_update.latitude),
                        "longitude": float(location_update.longitude),
                    },
                    "destination": {
                        "latitude": destination[0],
                        "longitude": destination[1],
                    }
                    if destination
                    else None,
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
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }

            # Always broadcast to admin dashboard
            rooms = ["admin:dashboard:drivers"]

            # If driver is on active booking, also broadcast to booking rooms
            if location_update.booking_id:
                rooms.extend(
                    [
                        f"booking:{location_update.booking_id}:all",  # All parties
                        f"booking:{location_update.booking_id}:customer",  # Customer
                        f"booking:{location_update.booking_id}:driver",  # Driver/technician
                    ]
                )

            sent_count = await ws_manager.send_event_to_rooms_with_deduplication(
                rooms=rooms, event=event_payload
            )

            logger.debug(
                f"Broadcast location update for driver {location_update.driver_id} "
                f"(booking: {location_update.booking_id or 'idle'}) "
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
                "latitude": 24.7136,         // Required
                "longitude": 46.6753,        // Required
                "booking_id": "uuid",        // Optional - server will lookup if not provided
                "accuracy": 10.5,            // Optional
                "speed": 45.5,               // Optional
                "heading": 180.0,            // Optional
                "is_moving": true            // Optional
            }
        }

        Note: driver_id is extracted from WebSocket connection context (JWT token),
        not from payload.

        Args:
            conn_info: WebSocket connection information (contains user_id = driver_id)
            data: Location update data from WebSocket message
        """
        try:
            # Extract driver_id from connection context (authenticated from JWT)
            driver_id = conn_info.user_id

            # Validate required fields (only coordinates are required)
            required_fields = ["latitude", "longitude"]
            missing_fields = [f for f in required_fields if f not in data]

            if missing_fields:
                # Send error back to driver
                ws_manager = get_websocket_manager()
                await ws_manager.send_to_connection(
                    conn_info.connection_id,
                    {
                        "type": "location_update_error",
                        "error": f"Missing required fields: {', '.join(missing_fields)}",
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                    },
                )
                return

            # Create schema object from WebSocket data
            try:
                location_data = LocationUpdateCreate(
                    booking_id=UUID(data["booking_id"])
                    if data.get("booking_id")
                    else None,
                    driver_id=driver_id,  # Use driver_id from connection context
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
            except ValidationError as e:
                # Send validation error back to driver
                ws_manager = get_websocket_manager()
                error_details = "; ".join(
                    [f"{err['loc'][0]}: {err['msg']}" for err in e.errors()]
                )
                await ws_manager.send_to_connection(
                    conn_info.connection_id,
                    {
                        "type": "location_update_error",
                        "error": f"Validation error: {error_details}",
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                    },
                )
                logger.error(f"LocationUpdateCreate validation error: {e}")
                return
            except Exception as e:
                # Send generic error back to driver
                ws_manager = get_websocket_manager()
                await ws_manager.send_to_connection(
                    conn_info.connection_id,
                    {
                        "type": "location_update_error",
                        "error": f"Error creating location update: {str(e)}",
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                    },
                )
                logger.error(f"Error creating LocationUpdateCreate: {e}", exc_info=True)
                return

            # Use the same create_location_update method (ensures identical behavior)
            result = await self.create_location_update(location_data)

            logger.info(
                f"✅ WebSocket location update successful: driver_id={driver_id}, "
                f"booking_id={result.booking_id or 'idle'}, "
                f"distance={result.distance_to_destination}km, eta={result.eta_minutes}min"
            )

            # Send success confirmation back to driver
            # Include active_booking info if driver is on booking, null if idle
            ws_manager = get_websocket_manager()
            ack_response: dict[str, Any] = {
                "type": "location_update_ack",
                "update_id": str(result.update_id),
                "timestamp": result.timestamp.isoformat(),
            }

            # Include booking info only if driver is on active booking
            if result.booking_id:
                ack_response["active_booking"] = {
                    "booking_id": str(result.booking_id),
                    "distance_km": float(result.distance_to_destination)
                    if result.distance_to_destination
                    else None,
                    "eta_minutes": result.eta_minutes,
                }
            else:
                ack_response["active_booking"] = None

            await ws_manager.send_to_connection(conn_info.connection_id, ack_response)

        except ValueError as e:
            # Invalid UUID or Decimal conversion
            logger.error(f"Invalid data format in WebSocket location update: {e}")
            ws_manager = get_websocket_manager()
            await ws_manager.send_to_connection(
                conn_info.connection_id,
                {
                    "type": "location_update_error",
                    "error": f"Invalid data format: {str(e)}",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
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
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                },
            )

    async def _should_update_personnel_location(
        self,
        driver_id: UUID,
        current_lat: Decimal,
        current_lon: Decimal,
    ) -> bool:
        """
        Determine if Personnel last_location should be updated using hybrid throttling.

        Returns True if EITHER:
        - More than 2 minutes since last update, OR
        - Moved more than 500 meters from last stored location

        This reduces DB writes by ~90% compared to updating every ping.

        Args:
            driver_id: Keycloak user_id (will be converted to personnel_id)
        """
        import httpx
        from app.core.config import CUSTOMERS_PARTNERS_BASE_URL

        try:
            # First, get personnel_id from user_id
            async with httpx.AsyncClient() as client:
                # Get personnel by user_id
                personnel_response = await client.get(
                    f"{CUSTOMERS_PARTNERS_BASE_URL}/v1/personnel/by-user/{driver_id}",
                    timeout=5.0,
                )

                if personnel_response.status_code != 200:
                    logger.warning(f"Could not find personnel for user_id {driver_id}")
                    return False  # Skip update if personnel not found

                response_data = personnel_response.json().get("data", {})
                # Handle double-wrapped response
                if "data" in response_data:
                    personnel_data = response_data["data"]
                else:
                    personnel_data = response_data

                personnel_id = personnel_data.get("personnel_id")

                if not personnel_id:
                    logger.warning(
                        f"No personnel_id found for user_id {driver_id}, response: {response_data}"
                    )
                    return False

                # Now check location with personnel_id
                response = await client.get(
                    f"{CUSTOMERS_PARTNERS_BASE_URL}/v1/personnel/{personnel_id}/location",
                    timeout=5.0,
                )

                if response.status_code != 200:
                    # Update if we can't fetch current data
                    return True

                response_data = response.json().get("data", {})
                # Handle double-wrapped response
                if "data" in response_data:
                    data = response_data["data"]
                else:
                    data = response_data

                last_update_str = data.get("last_location_update")
                last_coords = data.get("last_location_coordinates")

                logger.info(
                    f"Throttling check for personnel {personnel_id}: last_update={last_update_str}, last_coords={last_coords}"
                )

                # No previous update, should update
                if not last_update_str:
                    logger.debug(
                        "Personnel location update: no previous update, updating"
                    )
                    return True

                # Check time threshold (2 minutes = 120 seconds)
                last_time = datetime.fromisoformat(
                    last_update_str.replace("Z", "+00:00")
                )
                time_diff = (datetime.now(timezone.utc) - last_time).total_seconds()
                if time_diff > 120:
                    logger.debug(
                        f"Personnel location update: time threshold met ({time_diff:.0f}s)"
                    )
                    return True

                # Check distance threshold (500 meters = 0.5 km)
                if last_coords:
                    # Parse "24.7136, 46.6753" format
                    parts = last_coords.split(",")
                    if len(parts) == 2:
                        last_lat = float(parts[0].strip())
                        last_lon = float(parts[1].strip())

                        distance_km = self.calculate_distance(
                            float(current_lat), float(current_lon), last_lat, last_lon
                        )

                        if distance_km > 0.5:  # 500 meters
                            logger.debug(
                                f"Personnel location update: distance threshold met ({distance_km:.2f}km)"
                            )
                            return True
                else:
                    # No coordinates stored but timestamp exists - update to store coordinates
                    logger.debug(
                        "Personnel location update: timestamp exists but no coordinates, updating"
                    )
                    return True

                # Neither threshold met, skip update
                logger.debug(
                    f"Personnel location update: throttled (time_diff={time_diff:.0f}s, distance check skipped or < 500m)"
                )
                return False

        except Exception as e:
            logger.error(f"Error checking personnel location throttling: {e}")
            # Update on error to be safe
            return True

    async def _update_personnel_last_location(
        self,
        driver_id: UUID,
        latitude: Decimal,
        longitude: Decimal,
        address: str | None = None,
    ) -> None:
        """
        Update Personnel last_location in customers-partners service.

        This method is called only when throttling conditions are met
        (time > 2min OR distance > 500m).

        Args:
            driver_id: Keycloak user_id (will be converted to personnel_id)
        """
        import httpx
        from app.core.config import CUSTOMERS_PARTNERS_BASE_URL

        try:
            async with httpx.AsyncClient() as client:
                # First, get personnel_id from user_id
                personnel_response = await client.get(
                    f"{CUSTOMERS_PARTNERS_BASE_URL}/v1/personnel/by-user/{driver_id}",
                    timeout=5.0,
                )

                if personnel_response.status_code != 200:
                    logger.warning(f"Could not find personnel for user_id {driver_id}")
                    return

                response_data = personnel_response.json().get("data", {})
                # Handle double-wrapped response
                if "data" in response_data:
                    personnel_data = response_data["data"]
                else:
                    personnel_data = response_data

                personnel_id = personnel_data.get("personnel_id")

                if not personnel_id:
                    logger.warning(
                        f"No personnel_id found for user_id {driver_id}, response: {response_data}"
                    )
                    return

                # Update location with personnel_id
                payload = {
                    "last_location_coordinates": f"{latitude}, {longitude}",
                    "last_location_update": datetime.now(timezone.utc).isoformat(),
                }

                if address:
                    payload["last_location_address"] = address

                response = await client.patch(
                    f"{CUSTOMERS_PARTNERS_BASE_URL}/v1/personnel/{personnel_id}/location",
                    json=payload,
                    timeout=5.0,
                )

                if response.status_code == 200:
                    logger.info(
                        f"Updated personnel location: user_id={driver_id}, personnel_id={personnel_id}, coords={latitude},{longitude}"
                    )
                else:
                    logger.warning(
                        f"Failed to update personnel location: {response.status_code}, {response.text}"
                    )

        except Exception as e:
            logger.error(f"Error updating personnel location: {e}")
            # Don't fail the location update if personnel update fails
