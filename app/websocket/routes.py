"""
WebSocket endpoint routes for real-time communication.
"""

import logging
from typing import Optional
from uuid import UUID

from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Query, HTTPException

from app.core.auth import decode_token
from app.websocket.manager import get_websocket_manager

logger = logging.getLogger(__name__)
router = APIRouter()


def get_user_role_from_token(token_payload: dict) -> str:
    """
    Extract user role from Keycloak token.

    Checks realm_access.roles and resource_access for role information.
    """
    # Check realm roles
    realm_roles = token_payload.get("realm_access", {}).get("roles", [])

    # Priority order for role detection
    if "super_admin" in realm_roles:
        return "super_admin"
    if "admin" in realm_roles:
        return "admin"
    if "driver" in realm_roles:
        return "driver"
    if "technician" in realm_roles:
        return "technician"
    if "emergency_technician" in realm_roles:
        return "emergency_technician"
    if "tow_driver" in realm_roles:
        return "tow_driver"
    if "service_center_manager" in realm_roles:
        return "service_center_manager"
    if "service_center_admin" in realm_roles:
        return "service_center_admin"
    if "company_admin" in realm_roles or "company_manager" in realm_roles:
        return "company"

    # Default to customer
    return "customer"


async def authenticate_websocket(websocket: WebSocket, token: Optional[str]) -> dict:
    """
    Authenticate WebSocket connection using JWT token.

    Args:
        websocket: The WebSocket connection
        token: JWT token from query parameter

    Returns:
        Decoded token payload

    Raises:
        WebSocketDisconnect if authentication fails
    """
    if not token:
        await websocket.close(code=4001, reason="Missing authentication token")
        raise WebSocketDisconnect(code=4001)

    try:
        payload = decode_token(token)
        return payload
    except HTTPException:
        await websocket.close(code=4003, reason="Invalid authentication token")
        raise WebSocketDisconnect(code=4003)
    except Exception as e:
        logger.error(f"WebSocket authentication error: {e}")
        await websocket.close(code=4003, reason="Authentication failed")
        raise WebSocketDisconnect(code=4003)


@router.websocket("/ws/booking/{booking_id}")
async def booking_websocket(
    websocket: WebSocket,
    booking_id: UUID,
    token: Optional[str] = Query(None),
):
    """
    WebSocket endpoint for booking-specific real-time updates.

    Clients connect with their JWT token and automatically join the appropriate
    room based on their role:
    - Customers join: booking:{booking_id}:customer
    - Drivers/Technicians join: booking:{booking_id}:driver
    - Admins join: booking:{booking_id}:all (sees everything)

    Query Parameters:
        token: JWT authentication token

    Path Parameters:
        booking_id: The booking ID to subscribe to
    """
    # Authenticate
    token_payload = await authenticate_websocket(websocket, token)

    user_id = UUID(token_payload.get("sub"))
    user_role = get_user_role_from_token(token_payload)

    logger.info(
        f"Booking WebSocket connection attempt: user_id={user_id}, booking_id={booking_id}, role={user_role}"
    )

    # Determine rooms based on role
    initial_rooms = []
    if user_role in ("super_admin", "admin", "service_center_admin"):
        # Admins see all booking events
        initial_rooms.append(f"booking:{booking_id}:all")
        initial_rooms.append(f"booking:{booking_id}:admin")
    elif user_role in ("driver", "technician", "emergency_technician", "tow_driver"):
        initial_rooms.append(f"booking:{booking_id}:driver")
        initial_rooms.append(f"booking:{booking_id}:all")
    else:
        # Customer
        initial_rooms.append(f"booking:{booking_id}:customer")
        initial_rooms.append(f"booking:{booking_id}:all")

    manager = get_websocket_manager()
    conn_info = await manager.connect(
        websocket=websocket,
        user_id=user_id,
        user_role=user_role,
        initial_rooms=initial_rooms,
        metadata={"booking_id": str(booking_id)},
    )

    try:
        while True:
            # Receive messages from client
            data = await websocket.receive_json()
            await manager.handle_message(conn_info.connection_id, data)
    except WebSocketDisconnect:
        await manager.disconnect(conn_info.connection_id)
    except Exception as e:
        logger.error(f"WebSocket error: {e}", exc_info=True)
        await manager.disconnect(conn_info.connection_id)


@router.websocket("/ws/admin/dashboard")
async def admin_dashboard_websocket(
    websocket: WebSocket,
    token: Optional[str] = Query(None),
    rooms: Optional[str] = Query(None, description="Comma-separated room names"),
):
    """
    WebSocket endpoint for admin dashboard real-time updates.

    Admins can subscribe to:
    - admin:dashboard:bookings - All booking events
    - admin:dashboard:approvals - Pending approval alerts
    - admin:dashboard:drivers - Driver status/location updates

    Query Parameters:
        token: JWT authentication token
        rooms: Comma-separated list of rooms to join (default: all admin rooms)
    """
    # Authenticate
    token_payload = await authenticate_websocket(websocket, token)

    user_id = UUID(token_payload.get("sub"))
    user_role = get_user_role_from_token(token_payload)

    logger.info(
        f"Admin WebSocket connection attempt: user_id={user_id}, role={user_role}, realm_roles={token_payload.get('realm_access', {}).get('roles', [])}"
    )

    # Only admins can access dashboard (super_admin, admin, service_center_admin)
    if user_role not in ["super_admin", "admin", "service_center_admin"]:
        logger.warning(
            f"Admin WebSocket rejected: user_role={user_role} not in allowed roles"
        )
        await websocket.close(code=4003, reason="Admin access required")
        raise WebSocketDisconnect(code=4003)

    # Parse rooms or use defaults
    if rooms:
        initial_rooms = [r.strip() for r in rooms.split(",")]
    else:
        initial_rooms = [
            "admin:dashboard:bookings",
            "admin:dashboard:approvals",
            "admin:dashboard:dispatches",
            "admin:dashboard:drivers",
        ]

    manager = get_websocket_manager()
    conn_info = await manager.connect(
        websocket=websocket,
        user_id=user_id,
        user_role=user_role,
        initial_rooms=initial_rooms,
        metadata={"dashboard": True},
    )

    try:
        while True:
            data = await websocket.receive_json()
            await manager.handle_message(conn_info.connection_id, data)
    except WebSocketDisconnect:
        await manager.disconnect(conn_info.connection_id)
    except Exception as e:
        logger.error(f"Admin WebSocket error: {e}", exc_info=True)
        await manager.disconnect(conn_info.connection_id)


@router.websocket("/ws/driver/{driver_id}")
async def driver_websocket(
    websocket: WebSocket,
    driver_id: UUID,
    token: Optional[str] = Query(None),
):
    """
    WebSocket endpoint for driver/technician app.

    Drivers connect here to:
    - Receive booking assignments
    - Get approval responses
    - Receive customer messages

    They will be automatically subscribed to relevant booking rooms
    as they get assigned.

    Query Parameters:
        token: JWT authentication token

    Path Parameters:
        driver_id: The driver's personnel ID
    """
    # Authenticate
    token_payload = await authenticate_websocket(websocket, token)

    user_id = UUID(token_payload.get("sub"))
    user_role = get_user_role_from_token(token_payload)

    logger.info(
        f"Driver WebSocket connection attempt: user_id={user_id}, driver_id={driver_id}, role={user_role}"
    )

    # Verify role
    if user_role not in (
        "driver",
        "technician",
        "emergency_technician",
        "tow_driver",
        "super_admin",
        "admin",
        "service_center_admin",
    ):
        logger.warning(
            f"Driver WebSocket rejected: user_role={user_role} not in allowed roles"
        )
        await websocket.close(code=4003, reason="Driver/Technician access required")
        raise WebSocketDisconnect(code=4003)

    # Initial rooms - driver-specific channel
    initial_rooms = [f"driver:{driver_id}"]

    logger.info(
        f"🚗 Driver WebSocket connecting: driver_id={driver_id}, subscribing to rooms: {initial_rooms}"
    )

    manager = get_websocket_manager()
    conn_info = await manager.connect(
        websocket=websocket,
        user_id=user_id,
        user_role=user_role,
        initial_rooms=initial_rooms,
        metadata={"driver_id": str(driver_id)},
    )

    logger.info(
        f"✅ Driver WebSocket connected: connection_id={conn_info.connection_id}, rooms={initial_rooms}"
    )

    try:
        while True:
            data = await websocket.receive_json()
            await manager.handle_message(conn_info.connection_id, data)
    except WebSocketDisconnect:
        await manager.disconnect(conn_info.connection_id)
    except Exception as e:
        logger.error(f"Driver WebSocket error: {e}", exc_info=True)
        await manager.disconnect(conn_info.connection_id)


@router.websocket("/ws/service-center/{service_center_id}")
async def service_center_websocket(
    websocket: WebSocket,
    service_center_id: UUID,
    token: Optional[str] = Query(None),
):
    """
    WebSocket endpoint for service center admin dashboard.

    Service center admins connect here to receive real-time updates for:
    - New booking requests (pending approval)
    - Customer status updates (driving, arrived)
    - Body check photo submissions
    - Quotation approvals
    - Workflow progress updates
    - Booking completions

    Query Parameters:
        token: JWT authentication token

    Path Parameters:
        service_center_id: The service center ID
    """
    # Authenticate
    token_payload = await authenticate_websocket(websocket, token)

    user_id = UUID(token_payload.get("sub"))
    user_role = get_user_role_from_token(token_payload)

    logger.info(
        f"Service Center WebSocket connection attempt: user_id={user_id}, service_center_id={service_center_id}, role={user_role}"
    )

    # Only service center staff can access
    if user_role not in [
        "service_center_admin",
        "service_center_manager",
        "super_admin",
    ]:
        logger.warning(
            f"Service Center WebSocket rejected: user_role={user_role} not in allowed roles"
        )
        await websocket.close(code=4003, reason="Service center access required")
        raise WebSocketDisconnect(code=4003)

    # Subscribe to service center room only
    # Note: Do NOT subscribe to admin:dashboard:bookings as that would receive
    # events from ALL service centers, not just this one
    initial_rooms = [
        f"service_center:{service_center_id}",
    ]

    logger.info(
        f"🏢 Service Center WebSocket connecting: service_center_id={service_center_id}, rooms={initial_rooms}"
    )

    manager = get_websocket_manager()
    conn_info = await manager.connect(
        websocket=websocket,
        user_id=user_id,
        user_role=user_role,
        initial_rooms=initial_rooms,
        metadata={"service_center_id": str(service_center_id)},
    )

    logger.info(
        f"✅ Service Center WebSocket connected: connection_id={conn_info.connection_id}"
    )

    try:
        while True:
            data = await websocket.receive_json()
            await manager.handle_message(conn_info.connection_id, data)
    except WebSocketDisconnect:
        await manager.disconnect(conn_info.connection_id)
    except Exception as e:
        logger.error(f"Service Center WebSocket error: {e}", exc_info=True)
        await manager.disconnect(conn_info.connection_id)


@router.websocket("/ws/company/{company_id}")
async def company_websocket(
    websocket: WebSocket,
    company_id: UUID,
    token: Optional[str] = Query(None),
):
    """
    WebSocket endpoint for company (B2B) dashboard.

    Companies connect here to receive real-time updates for all their bookings:
    - Booking status changes
    - Driver assignments and arrivals
    - Body check photo submissions/approvals
    - Inspection pricing approvals
    - Service completion
    - Payment status updates

    Query Parameters:
        token: JWT authentication token

    Path Parameters:
        company_id: The company ID

    Example:
        ws://localhost:8003/ops-tracking/v1/ws/company/{company_id}?token=JWT_TOKEN
    """
    # Authenticate
    token_payload = await authenticate_websocket(websocket, token)

    user_id = UUID(token_payload.get("sub"))
    user_role = get_user_role_from_token(token_payload)

    logger.info(
        f"Company WebSocket connection attempt: user_id={user_id}, company_id={company_id}, role={user_role}"
    )

    # Subscribe to company-wide booking events room
    # This room receives all events for bookings belonging to this company
    initial_rooms = [
        f"company:{company_id}:bookings",
    ]

    logger.info(
        f"🏢 Company WebSocket connecting: company_id={company_id}, rooms={initial_rooms}"
    )

    manager = get_websocket_manager()
    conn_info = await manager.connect(
        websocket=websocket,
        user_id=user_id,
        user_role=user_role,
        initial_rooms=initial_rooms,
        metadata={"company_id": str(company_id)},
    )

    logger.info(
        f"✅ Company WebSocket connected: connection_id={conn_info.connection_id}"
    )

    try:
        while True:
            data = await websocket.receive_json()
            await manager.handle_message(conn_info.connection_id, data)
    except WebSocketDisconnect:
        await manager.disconnect(conn_info.connection_id)
    except Exception as e:
        logger.error(f"Company WebSocket error: {e}", exc_info=True)
        await manager.disconnect(conn_info.connection_id)


@router.get("/ws/stats")
async def websocket_stats():
    """
    Get WebSocket connection statistics.

    Returns connection counts, room information, etc.
    """
    manager = get_websocket_manager()
    return manager.get_stats()
