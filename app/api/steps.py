"""
REST API endpoints for driver step management.
"""

import logging
from typing import Optional, List
from uuid import UUID
from datetime import datetime, timezone

import httpx
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.auth import get_current_user, get_current_user_with_auth
from app.core.config import BOOKING_ENGAGEMENT_BASE_URL
from app.core.dependencies import get_user_language
from app.core.translation_utils import raise_translated_error
from app.services.step_service import get_step_service
from app.services.fee_service import get_fee_service
from app.models.driver_steps import ServiceType
from app.events import ActorRole
from app.events.publisher import publish_event
from app.events.schemas import EventType, LocationCoordinates

logger = logging.getLogger(__name__)

router = APIRouter()


# =============================================================================
# Request/Response Schemas
# =============================================================================


class InitializeStepsRequest(BaseModel):
    """Request to initialize steps for a booking."""

    booking_id: UUID = Field(..., description="Booking ID")
    service_type: Optional[str] = Field(
        None, description="Legacy service type (deprecated, use routing_option instead)"
    )
    routing_option: Optional[str] = Field(
        None,
        description="Routing/fulfillment type: hakim_van, hakim_valet, service_centre, towing",
    )
    price_mode: str = Field(
        "show_price", description="Price mode: show_price or contact_call_centre"
    )
    payment_method: Optional[str] = Field(
        None,
        description="Payment method: cod (cash on delivery), online, etc. If cod, payment_collection step is included.",
    )
    driver_id: Optional[UUID] = Field(
        None,
        description="Assigned driver/technician personnel ID (optional for service_centre)",
    )
    start_immediately: bool = Field(
        False,
        description="If True, sets first action step to IN_PROGRESS (express). If False, all steps are PENDING (scheduled).",
    )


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


class ReportCustomerAvailabilityRequest(BaseModel):
    """Request to report customer availability status."""

    is_available: bool = Field(
        ..., description="Whether customer is available at location"
    )
    note: Optional[str] = Field(
        None, description="Driver notes about customer availability"
    )
    wait_time_minutes: Optional[int] = Field(
        None, ge=0, description="How long driver waited (in minutes)"
    )
    contact_attempts: int = Field(
        default=0, ge=0, description="Number of contact attempts made"
    )
    next_action: Optional[str] = Field(
        None, description="Recommended next action: reschedule, cancel, wait"
    )


class ReportCustomerAvailabilityResponse(BaseModel):
    """Response for customer availability report."""

    success: bool = Field(..., description="Whether the report was successful")
    message: str = Field(..., description="Response message")
    event_emitted: bool = Field(
        ..., description="Whether an event was emitted (only for not available)"
    )


class InternalCompleteStepRequest(BaseModel):
    """Internal request to complete a step using driver's personnel_id."""

    driver_personnel_id: UUID = Field(
        ..., description="Driver's personnel ID to use as actor_id"
    )
    customer_received_at: Optional[str] = Field(
        None,
        description="ISO timestamp when customer confirmed receipt (bypasses HTTP check)",
    )
    dispatch_id: Optional[UUID] = Field(
        None,
        description="Dispatch ID to use for auto-completing dispatch (avoids authorization issues)",
    )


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
    actor: str = Field(
        ...,
        description="Who performs this step: driver, service_center, customer, admin, etc.",
    )
    requires_approval: bool = False
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True


class VehicleDetails(BaseModel):
    """Vehicle details for a booking including VIN verification status."""

    vehicle_id: Optional[str] = Field(None, description="Vehicle ID")
    make: Optional[str] = Field(None, description="Vehicle make/brand")
    model: Optional[str] = Field(None, description="Vehicle model")
    year: Optional[int] = Field(None, description="Vehicle year")
    color: Optional[str] = Field(None, description="Vehicle color")
    license_plate: Optional[str] = Field(None, description="Vehicle license plate")
    vin_s3_url: Optional[str] = Field(None, description="VIN image S3 URL")
    vin_signed_url: Optional[str] = Field(None, description="VIN image signed URL")
    # VIN verification status (permanent, per-vehicle)
    vin_verified: bool = Field(
        False,
        description="Whether VIN has been verified by a driver. Once verified, stays verified for all future bookings.",
    )
    vin_verified_at: Optional[datetime] = Field(
        None, description="Timestamp when VIN was verified"
    )


class BookingStepsResponse(BaseModel):
    """Response schema for booking steps with vehicle details and VIN verification status."""

    booking_id: UUID = Field(..., description="Booking ID")
    vehicle_details: Optional[VehicleDetails] = Field(
        None,
        description="Vehicle details including VIN verification status. vin_verified=true means driver doesn't need to verify VIN.",
    )
    steps: List[StepResponse] = Field(..., description="List of workflow steps")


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


class AddonFeeItem(BaseModel):
    """Addon item (nested under services)."""

    name: str = Field(..., description="Name of the addon")
    description: str = Field(..., description="Description of the addon")
    price: float = Field(..., description="Price for this addon")
    type: str = Field(default="addon", description="Type: 'addon'")


class ServiceFeeItem(BaseModel):
    """Service item with optional addons."""

    name: str = Field(..., description="Name of the service")
    description: str = Field(..., description="Description of the service")
    price: float = Field(..., description="Price for this service")
    type: str = Field(default="service", description="Type: 'service'")
    addons: List[AddonFeeItem] = Field(
        default_factory=list,
        description="List of addons for this service (empty array if no addons)",
    )


class PartFeeItem(BaseModel):
    """Part item (no addons)."""

    name: str = Field(..., description="Name of the part")
    description: str = Field(..., description="Description of the part")
    price: float = Field(..., description="Price for this part")
    type: str = Field(default="part", description="Type: 'part'")


# Union type for fee breakdown items
FeeBreakdownItem = ServiceFeeItem | PartFeeItem


class FeeDetailsResponse(BaseModel):
    """Response schema for fee details."""

    booking_id: str = Field(..., description="Booking ID")
    quotation_id: Optional[str] = Field(
        None, description="Quotation ID if quote-based pricing"
    )
    price_mode: str = Field(
        ..., description="Price mode: 'show_price' or 'contact_call_centre'"
    )
    fee_breakdown: List[ServiceFeeItem | PartFeeItem] = Field(
        ..., description="List of fee items (services and parts) with breakdown"
    )
    subtotal: float = Field(..., description="Subtotal")
    total: float = Field(..., description="Total amount")
    currency: str = Field(default="IQD", description="Currency code")
    is_express: Optional[bool] = Field(
        None, description="True when quotation is express (25% surcharge applied)"
    )
    express_surcharge_amount: Optional[float] = Field(
        None,
        description="Express surcharge amount (25% of services+parts) when is_express",
    )
    round_off_amount: Optional[float] = Field(
        None,
        description="Round-off amount when express subtotal is rounded up to nearest 50 IQD",
    )
    total_explanation: Optional[str] = Field(
        None,
        description="One-line explanation for total when express (amount before round, rounded value, round-off)",
    )


class BatchFeeDetailsRequest(BaseModel):
    """Request for batch fee details (multiple bookings)."""

    booking_ids: List[UUID] = Field(
        ..., min_length=1, description="List of booking IDs (min 1)"
    )


class BatchFeeDetailsFailedItem(BaseModel):
    """One failed booking in batch fee details."""

    booking_id: UUID = Field(..., description="Booking ID that failed")
    error: str = Field(..., description="Error message")


class BatchFeeDetailsResponse(BaseModel):
    """Response for batch fee details."""

    fee_details: List[FeeDetailsResponse] = Field(
        default_factory=list, description="Fee details per booking"
    )
    failed: List[BatchFeeDetailsFailedItem] = Field(
        default_factory=list, description="Bookings that failed to fetch"
    )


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
# Helper Functions
# =============================================================================


async def handle_first_step_start(
    booking_id: UUID,
    step,
    authorization: str,
    db: AsyncSession,
    user_lang: str = "en",
) -> None:
    """
    Handle starting the first step (drive_to_location) for scheduled bookings.

    This function:
    1. Calls booking-engagement to start the dispatch (ACCEPTED → IN_PROGRESS)
    2. Emits service.started event
    3. Updates booking status to in_progress

    This is called automatically when driver starts step 1 (step_order=1) via update_step.
    For quick service, this is already done on accept, so this is only for scheduled bookings.

    Args:
        booking_id: The booking ID
        step: The step object (should be drive_to_location with order=1)
        authorization: The authorization header (Bearer token)
        db: Database session

    Raises:
        HTTPException: If dispatch start fails
    """
    # Only proceed if this is step 1 (drive_to_location)
    if step.step_order != 1:
        return

    # Only proceed if step name is drive_to_location
    if step.step_name != "drive_to_location":
        logger.warning(
            f"Step order 1 is not drive_to_location for booking {booking_id}, "
            f"got {step.step_name}. Skipping dispatch start."
        )
        return

    logger.info(
        f"Starting first step (drive_to_location) for booking {booking_id}. "
        f"Will trigger dispatch start."
    )

    # Call booking-engagement to start dispatch
    dispatch_url = (
        f"{BOOKING_ENGAGEMENT_BASE_URL}/dispatches/booking/{booking_id}/start"
    )
    logger.info(f"Calling booking-engagement at URL: {dispatch_url}")

    try:
        async with httpx.AsyncClient() as client:
            # Call endpoint that finds dispatch by booking and starts it
            response = await client.post(
                dispatch_url,
                headers={"Authorization": authorization},
                timeout=10.0,
            )
            if response.status_code not in (200, 201):
                logger.error(
                    f"Failed to start dispatch for booking {booking_id}: "
                    f"{response.status_code} - {response.text}"
                )
                # If booking-engagement rejects the start (e.g., too early for scheduled,
                # wrong dispatch status, not assigned, etc.), return that as a client error
                # instead of masking it as OPS_E003 (500).
                if 400 <= response.status_code < 500:
                    message = None
                    try:
                        data = response.json()
                        if isinstance(data, dict):
                            if isinstance(data.get("detail"), str):
                                message = data["detail"]
                            elif isinstance(data.get("message"), str):
                                message = data["message"]
                            elif isinstance(data.get("error"), dict):
                                err = data["error"]
                                if isinstance(err.get("message"), str):
                                    message = err["message"]
                                elif err.get("details") is not None:
                                    message = str(err.get("details"))
                    except Exception:
                        message = None

                    raise HTTPException(
                        status_code=response.status_code,
                        detail=message or "Cannot start service at this time.",
                    )

                await raise_translated_error(
                    "OPS_E003", user_lang, status.HTTP_500_INTERNAL_SERVER_ERROR
                )

            logger.info(
                f"Successfully started dispatch for booking {booking_id}. "
                f"Dispatch is now IN_PROGRESS, service.started event emitted."
            )

    except httpx.HTTPError as e:
        logger.error(
            f"HTTP error calling booking-engagement to start dispatch "
            f"for booking {booking_id}: {e}"
        )
        await raise_translated_error(
            "OPS_E003", user_lang, status.HTTP_500_INTERNAL_SERVER_ERROR
        )


# =============================================================================
# Endpoints
# =============================================================================


@router.post(
    "/steps/initialize",
    response_model=List[StepResponse],
    status_code=status.HTTP_201_CREATED,
    summary="Initialize workflow steps for a booking",
    description="Create all workflow steps for a booking based on routing_option and price_mode. Use start_immediately=true for express bookings, false for scheduled. Idempotent - returns existing steps if already created.",
)
async def initialize_steps(
    request: InitializeStepsRequest,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user),
    user_lang: str = Depends(get_user_language),
):
    """
    Initialize all workflow steps for a booking.

    Parameters:
    - routing_option: Determines workflow (hakim_van, hakim_valet, service_centre, towing)
    - price_mode: Determines if quotation steps are inserted (show_price vs contact_call_centre)
    - start_immediately=true: Express - first action step IN_PROGRESS, others PENDING
    - start_immediately=false: Scheduled - all steps PENDING

    Idempotent: Safe to call multiple times, returns existing steps if already created.
    """
    # Map routing_option to ServiceType
    service_type_mapping = {
        "hakim_van": ServiceType.HAKIM_VAN,
        "hakim_valet": ServiceType.HAKIM_VALET,
        "service_centre": ServiceType.SERVICE_CENTER,
        "service_center": ServiceType.SERVICE_CENTER,
        "tow_partner": ServiceType.TOWING,
        # Legacy support
        "general_repair": ServiceType.GENERAL_REPAIR,
        "quick_service": ServiceType.QUICK_SERVICE,
        "emergency": ServiceType.EMERGENCY,
        "tow": ServiceType.TOW,
        "towing": ServiceType.TOWING,  # Legacy support
    }

    # Determine which field to use (routing_option takes priority)
    service_type_key = request.routing_option or request.service_type

    if not service_type_key:
        await raise_translated_error("OPS_E001", user_lang, status.HTTP_400_BAD_REQUEST)

    service_type = service_type_mapping.get(service_type_key)

    if not service_type:
        await raise_translated_error("OPS_E001", user_lang, status.HTTP_400_BAD_REQUEST)

    # For service_centre, driver_id is optional
    if service_type == ServiceType.SERVICE_CENTER and not request.driver_id:
        # Use a system UUID for service center (no driver)
        driver_id = UUID("00000000-0000-0000-0000-000000000000")
    else:
        driver_id = request.driver_id
        if not driver_id:
            await raise_translated_error(
                "OPS_E002", user_lang, status.HTTP_400_BAD_REQUEST
            )

    service = get_step_service(db)

    try:
        # Choose initialization method based on start_immediately flag
        if request.start_immediately:
            # Express: first action step IN_PROGRESS, others PENDING
            steps = await service.initialize_drive_step(
                booking_id=request.booking_id,
                service_type=service_type,
                driver_id=driver_id,
                price_mode=request.price_mode,
                payment_method=request.payment_method,
            )
        else:
            # Scheduled: all steps PENDING
            steps = await service.initialize_steps_pending(
                booking_id=request.booking_id,
                service_type=service_type,
                driver_id=driver_id,
                price_mode=request.price_mode,
                payment_method=request.payment_method,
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
                actor=s.actor or "driver",  # Default to "driver" if not set
            )
            for s in steps
        ]

    except Exception as e:
        logger.error(f"Error initializing steps: {e}", exc_info=True)
        await raise_translated_error(
            "OPS_E003", user_lang, status.HTTP_500_INTERNAL_SERVER_ERROR
        )


def get_dynamic_display_name(
    step_name: str,
    step_status: str,
    body_check_approval_status: Optional[str],
    original_display_name: str,
    service_type: Optional[str] = None,
) -> str:
    """
    Compute dynamic display name based on step status and approval state.

    For check_car step in Hakim Van:
    - Photos Approved: "Car Checked" (regardless of step status - even if step is "completed")
    - Photos Submitted (waiting approval): "Pending Approval" (regardless of step status - even if step is "completed")
    - In Progress (no photos submitted): "Car Checking"
    - Pending: "Car Check"

    For Hakim Van specific steps:
    - fix_car: in_progress → "Fixing Car", completed → "Car Fixed"
    - payment_collection: completed → "Payment Completed"
    - car_delivered_confirmation: in_progress → "Car Delivering", completed → "Car Delivered"

    IMPORTANT: When frontend submits photos AND completes the step simultaneously:
    - Step status = "completed"
    - body_check_approval_status = "submitted"
    - Result: "Pending Approval" ✓ (correct - photos are waiting for customer approval)

    Once customer approves:
    - Step status = "completed"
    - body_check_approval_status = "approved"
    - Result: "Car Checked" ✓ (correct - all done)
    """
    # Handle check_car step (applies to all service types)
    if step_name == "check_car":
        # Priority 1: If photos are approved, show "Car Checked" (regardless of step status)
        # This handles: step completed + photos approved = "Car Checked"
        if body_check_approval_status == "approved":
            return "Car Checked"

        # Priority 2: If photos are submitted (waiting for approval), show "Pending Approval" (regardless of step status)
        # This handles: step completed + photos submitted = "Pending Approval" (waiting for customer)
        if body_check_approval_status == "submitted":
            return "Pending Approval"

        # Priority 3: If step is in progress and no photos submitted yet, show "Car Checking"
        if step_status == "in_progress":
            return "Car Checking"

        # Default: use original display name (e.g., "Car Check" for pending)
        return original_display_name

    # Handle Hakim Van specific step display names
    if service_type == "hakim_van":
        # fix_car step
        if step_name == "fix_car":
            if step_status == "completed":
                return "Car Fixed"
            elif step_status == "in_progress":
                return "Fixing Car"
            # pending: keep original "Fix Car"
            return original_display_name

        # payment_collection step
        if step_name == "payment_collection":
            if step_status == "completed":
                return "Payment Completed"
            # pending/in_progress: keep original "Payment Collection"
            return original_display_name

        # car_delivered_confirmation step
        if step_name == "car_delivered_confirmation":
            if step_status == "completed":
                return "Car Delivered"
            elif step_status == "in_progress":
                return "Car Delivering"
            # pending: keep original "Car Delivery"
            return original_display_name

    # Handle Towing specific step display names
    if service_type in ["towing", "tow_partner"]:
        # towing step
        if step_name == "towing":
            if step_status == "completed":
                return "Towing Done"
            elif step_status == "in_progress":
                return "Towing Car"
            # pending: keep original "Tow Car"
            return original_display_name

        # payment_collection step
        if step_name == "payment_collection":
            if step_status == "completed":
                return "Payment Collected"
            elif step_status == "in_progress":
                return "Collecting Payment"
            # pending: keep original "Collect Payment"
            return original_display_name

        # car_delivered_confirmation step
        if step_name == "car_delivered_confirmation":
            if step_status == "completed":
                return "Car Delivered"
            elif step_status == "in_progress":
                return "Car Delivering"
            # pending: keep original "Car Delivery Confirmation"
            return original_display_name

    # Default: use original display name for all other cases
    return original_display_name


@router.get(
    "/bookings/{booking_id}/steps",
    response_model=BookingStepsResponse,
    summary="Get all steps for a booking",
    description="Retrieve all workflow steps for a booking in order, including vehicle details and VIN verification status.",
)
async def get_booking_steps(
    booking_id: UUID,
    db: AsyncSession = Depends(get_db),
    user_auth: tuple = Depends(get_current_user_with_auth),
):
    """Get all steps for a booking with dynamic display names, vehicle details, and VIN verification status."""
    current_user, authorization = user_auth
    service = get_step_service(db)
    steps = await service.get_steps(booking_id)

    # Initialize response data
    body_check_approval_status = None
    vehicle_details = None
    payment_method = (
        None  # From booking; used to skip payment_collection when paid online
    )

    try:
        import asyncio

        from app.core.config import CUSTOMER_MANAGMENT_BASE_URL

        # Use shorter timeout to avoid holding DB connection too long
        # These are supplementary calls - steps will still return if these fail
        async with httpx.AsyncClient(timeout=3.0) as client:
            # Step 1: Fetch dispatch data (includes booking with vehicle_id) and body check status in parallel
            # This is much faster than calling the full /bookings/{id} endpoint
            dispatch_url = (
                f"{BOOKING_ENGAGEMENT_BASE_URL}/dispatches/booking/{booking_id}"
            )
            body_check_url = f"{BOOKING_ENGAGEMENT_BASE_URL}/dispatches/bookings/{booking_id}/body-check-status"

            logger.info(
                f"Fetching dispatch and body check data in parallel for {booking_id}"
            )

            dispatch_task = client.get(
                dispatch_url, headers={"Authorization": authorization}
            )
            body_check_task = client.get(
                body_check_url, headers={"Authorization": authorization}
            )

            dispatch_response, body_check_response = await asyncio.gather(
                dispatch_task, body_check_task, return_exceptions=True
            )

            # Extract vehicle_id from dispatch's embedded booking
            vehicle_id = None
            if (
                not isinstance(dispatch_response, Exception)
                and dispatch_response.status_code == 200
            ):
                dispatch_data = dispatch_response.json()
                if "data" in dispatch_data:
                    dispatch_data = dispatch_data["data"]

                dispatches = dispatch_data.get("dispatches", [])
                if dispatches:
                    latest_dispatch = dispatches[0]
                    booking_data = latest_dispatch.get("booking", {})
                    vehicle_id = booking_data.get("vehicle_id")
                    payment_method = booking_data.get("payment_method")
                    logger.info(
                        f"Got vehicle_id from dispatch: {vehicle_id}, payment_method: {payment_method}"
                    )

            # Step 2: If we have vehicle_id, fetch vehicle details from customers-partners (fast endpoint)
            if vehicle_id and CUSTOMER_MANAGMENT_BASE_URL:
                try:
                    vehicle_url = f"{CUSTOMER_MANAGMENT_BASE_URL}/vehicles/{vehicle_id}"
                    logger.info(f"Fetching vehicle details from: {vehicle_url}")
                    vehicle_response = await client.get(
                        vehicle_url, headers={"Authorization": authorization}
                    )

                    if vehicle_response.status_code == 200:
                        vehicle_resp = vehicle_response.json()
                        vehicle_data = (
                            vehicle_resp.get("data")
                            if "data" in vehicle_resp
                            else vehicle_resp
                        )

                        if vehicle_data:
                            # Parse vin_verified_at if present
                            vin_verified_at_parsed = None
                            vin_verified_at_str = vehicle_data.get("vin_verified_at")
                            if vin_verified_at_str:
                                try:
                                    if isinstance(vin_verified_at_str, str):
                                        vin_verified_at_str = (
                                            vin_verified_at_str.replace("Z", "+00:00")
                                        )
                                        vin_verified_at_parsed = datetime.fromisoformat(
                                            vin_verified_at_str
                                        )
                                except (ValueError, TypeError) as e:
                                    logger.debug(
                                        f"Failed to parse vin_verified_at: {vin_verified_at_str}, error: {e}"
                                    )

                            vehicle_details = VehicleDetails(
                                vehicle_id=str(vehicle_id),
                                make=vehicle_data.get("make"),
                                model=vehicle_data.get("model"),
                                year=vehicle_data.get("year"),
                                color=vehicle_data.get("color"),
                                license_plate=vehicle_data.get("license_plate"),
                                vin_s3_url=vehicle_data.get("vin_s3_url"),
                                vin_signed_url=vehicle_data.get("vin_signed_url"),
                                vin_verified=vehicle_data.get("vin_verified", False),
                                vin_verified_at=vin_verified_at_parsed,
                            )

                            logger.info(
                                f"Got vehicle details for booking {booking_id}, vin_verified={vehicle_details.vin_verified}"
                            )
                    else:
                        logger.warning(
                            f"Failed to fetch vehicle data: {vehicle_response.status_code}"
                        )
                except Exception as e:
                    logger.warning(f"Failed to fetch vehicle details: {e}")

            # Process body check response
            if (
                not isinstance(body_check_response, Exception)
                and body_check_response.status_code == 200
            ):
                data = body_check_response.json()
                if "data" in data:
                    body_check_approval_status = data["data"].get(
                        "body_check_approval_status"
                    )
                else:
                    body_check_approval_status = data.get("body_check_approval_status")
                logger.info(
                    f"Extracted body_check_approval_status: {body_check_approval_status}"
                )

    except Exception as e:
        logger.warning(f"Failed to fetch additional data for booking {booking_id}: {e}")
        # Continue with whatever data we have

    # Skip payment_collection step when payment is not COD (e.g. customer paid online after inspection)
    if payment_method and str(payment_method).lower() != "cod":
        steps = [s for s in steps if s.step_name != "payment_collection"]
        logger.info(
            f"Skipping payment_collection step for booking {booking_id} (payment_method={payment_method})"
        )

    # Build steps list
    steps_list = [
        StepResponse(
            step_id=s.step_id,
            booking_id=s.booking_id,
            service_type=s.service_type,
            step_name=s.step_name,
            step_display_name=get_dynamic_display_name(
                s.step_name,
                s.status,
                body_check_approval_status,
                s.step_display_name,
                s.service_type,
            ),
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
            actor=s.actor or "driver",  # Default to "driver" if not set
        )
        for s in steps
    ]

    return BookingStepsResponse(
        booking_id=booking_id,
        vehicle_details=vehicle_details,
        steps=steps_list,
    )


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
    user_auth: tuple = Depends(get_current_user_with_auth),
):
    """Get current active step with dynamic display name."""
    current_user, authorization = user_auth
    service = get_step_service(db)
    step = await service.get_current_step(booking_id)

    if not step:
        return None

    # Fetch body check approval status from booking-engagement
    body_check_approval_status = None
    try:
        async with httpx.AsyncClient() as client:
            url = f"{BOOKING_ENGAGEMENT_BASE_URL}/dispatches/bookings/{booking_id}/body-check-status"
            logger.info(f"[get_current_step] Fetching body check status from: {url}")
            logger.info(
                f"[get_current_step] Authorization header present: {bool(authorization)}, header length: {len(authorization) if authorization else 0}"
            )
            response = await client.get(
                url, headers={"Authorization": authorization}, timeout=5.0
            )
            logger.info(
                f"[get_current_step] Body check status response: status={response.status_code}, body={response.text[:200]}"
            )
            if response.status_code == 200:
                data = response.json()
                # Handle both wrapped and direct response formats
                if "data" in data:
                    body_check_approval_status = data["data"].get(
                        "body_check_approval_status"
                    )
                else:
                    body_check_approval_status = data.get("body_check_approval_status")
                logger.info(
                    f"[get_current_step] Extracted body_check_approval_status: {body_check_approval_status}, step={step.step_name}, status={step.status}"
                )
    except Exception as e:
        logger.warning(
            f"Failed to fetch body check approval status for booking {booking_id}: {e}"
        )

    return StepResponse(
        step_id=step.step_id,
        booking_id=step.booking_id,
        service_type=step.service_type,
        step_name=step.step_name,
        step_display_name=get_dynamic_display_name(
            step.step_name,
            step.status,
            body_check_approval_status,
            step.step_display_name,
            step.service_type,
        ),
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
        actor=step.actor or "driver",  # Default to "driver" if not set
    )


@router.post(
    "/bookings/{booking_id}/steps/{step_id}/internal/complete",
    response_model=StepResponse,
    summary="Internal endpoint to complete car_delivered_confirmation step",
    description="Internal endpoint called by booking-engagement to auto-complete car_delivered_confirmation step after customer confirms receipt. Uses driver's personnel_id as actor.",
    tags=["Driver Steps"],
)
async def internal_complete_step(
    booking_id: UUID,
    step_id: UUID,
    request: InternalCompleteStepRequest,
    db: AsyncSession = Depends(get_db),
    user_auth: tuple = Depends(get_current_user_with_auth),
):
    """
    Internal endpoint to complete car_delivered_confirmation step.
    Called by booking-engagement after customer confirms car receipt.
    Uses driver's personnel_id as actor_id to complete the step.
    """
    current_user, authorization = user_auth
    service = get_step_service(db)

    logger.info(
        f"[INTERNAL_COMPLETE_STEP] Received request to complete step "
        f"booking_id={booking_id}, step_id={step_id}, "
        f"driver_personnel_id={request.driver_personnel_id}, "
        f"user_id={current_user.get('sub') if current_user else None}"
    )

    # Use driver's personnel_id as actor_id
    actor_id = request.driver_personnel_id
    actor_role = ActorRole.DRIVER

    try:
        # Parse customer_received_at if provided
        customer_received_at_dt = None
        if request.customer_received_at:
            customer_received_at_dt = datetime.fromisoformat(
                request.customer_received_at.replace("Z", "+00:00")
            )

        # Complete the step - this will verify customer_received_at is set
        step = await service.complete_step(
            booking_id=booking_id,
            step_id=step_id,
            actor_id=actor_id,
            actor_role=actor_role,
            metadata=None,
            authorization=authorization,
            customer_received_at=customer_received_at_dt,
            dispatch_id=request.dispatch_id,
        )

        logger.info(
            f"Internal completion of car_delivered_confirmation step successful "
            f"booking_id={booking_id}, step_id={step_id}, driver_personnel_id={actor_id}"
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
            actor=actor_role.value,
            requires_approval=step.step_data.get("requires_approval", False)
            if step.step_data
            else False,
            created_at=step.created_at,
            updated_at=step.updated_at,
        )
    except ValueError as e:
        logger.error(
            f"Validation error completing step: {e} "
            f"booking_id={booking_id}, step_id={step_id}"
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e),
        )
    except Exception as e:
        logger.error(
            f"Error completing step internally: {e} "
            f"booking_id={booking_id}, step_id={step_id}",
            exc_info=True,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to complete step: {str(e)}",
        )


@router.patch(
    "/bookings/{booking_id}/steps/{step_id}",
    response_model=StepResponse,
    summary="Update step status",
    description="Start, complete, or skip a step. Publishes real-time events. When starting step 1 (drive_to_location), automatically starts the dispatch.",
)
async def update_step(
    booking_id: UUID,
    step_id: UUID,
    request: UpdateStepRequest,
    db: AsyncSession = Depends(get_db),
    user_auth: tuple = Depends(get_current_user_with_auth),
    user_lang: str = Depends(get_user_language),
):
    """
    Update step status (start/complete/skip).

    Special behavior for step 1 (drive_to_location):
    - When starting step 1, automatically calls booking-engagement to start the dispatch
    - This transitions dispatch from ACCEPTED → IN_PROGRESS
    - Emits service.started event
    - Updates booking status to in_progress

    This handles scheduled bookings where driver accepts (creates PENDING steps),
    then clicks "Drive to location" to actually start the service.
    """
    current_user, authorization = user_auth
    service = get_step_service(db)
    actor_id = UUID(current_user.get("sub"))
    actor_role = get_actor_role(current_user)

    metadata = None
    if request.metadata:
        metadata = request.metadata.model_dump(exclude_none=True)

    try:
        if request.action == "start":
            # Check if this is step 1 to determine if we should skip the step event
            # (service.started event is more important and will be emitted instead)
            step_to_check = await service._get_step(booking_id, step_id)
            is_first_step = step_to_check.step_order == 1

            # If driver is starting fix_car or towing, warn/block if body check photos are not yet approved
            if step_to_check.step_name in ("fix_car", "towing"):
                try:
                    async with httpx.AsyncClient() as client:
                        url = f"{BOOKING_ENGAGEMENT_BASE_URL}/dispatches/bookings/{booking_id}/body-check-status"
                        logger.info(
                            f"[update_step] Validating body check approval before starting {step_to_check.step_name}, url={url}"
                        )
                        resp = await client.get(
                            url,
                            headers={"Authorization": authorization}
                            if authorization
                            else {},
                            timeout=5.0,
                        )
                        logger.info(
                            f"[update_step] Body check status for {step_to_check.step_name}: status={resp.status_code}, body={resp.text[:200]}"
                        )
                        if resp.status_code == 200:
                            data = resp.json()
                            if "data" in data:
                                body_status = data["data"].get(
                                    "body_check_approval_status"
                                )
                            else:
                                body_status = data.get("body_check_approval_status")

                            if body_status != "approved":
                                # Photos are either not submitted, still submitted (pending), or rejected.
                                # Return a 400 so driver app can show a warning toast.
                                # We do this BEFORE starting the step so no state is changed.
                                step_display_name = (
                                    "Fix Car"
                                    if step_to_check.step_name == "fix_car"
                                    else "Towing"
                                )
                                detail = (
                                    f"Cannot start {step_display_name}: body check photos are not yet approved by the customer. "
                                    "Please wait for the customer to approve the body check before proceeding."
                                )
                                raise HTTPException(
                                    status_code=status.HTTP_400_BAD_REQUEST,
                                    detail=detail,
                                )
                        else:
                            # If we cannot verify, just log and continue (fail-open)
                            logger.warning(
                                f"[update_step] Failed to validate body check status before {step_to_check.step_name} "
                                f"for booking {booking_id}: HTTP {resp.status_code}"
                            )
                except HTTPException:
                    # Re-raise HTTPException so FastAPI returns it to the client
                    raise
                except Exception as e:
                    # Network or parsing error – log and continue without blocking
                    logger.warning(
                        f"[update_step] Error checking body check approval before {step_to_check.step_name} for booking {booking_id}: {e}",
                        exc_info=True,
                    )

            step = await service.start_step(
                booking_id=booking_id,
                step_id=step_id,
                actor_id=actor_id,
                actor_role=actor_role,
                metadata=metadata,
                skip_event=is_first_step,  # Skip driver.step_updated for step 1
            )

            # If this is step 1 (drive_to_location), start the dispatch
            # This handles scheduled bookings where steps are created as PENDING on accept
            # This will emit service.started event which is more comprehensive
            if is_first_step:
                await handle_first_step_start(
                    booking_id=booking_id,
                    step=step,
                    authorization=authorization,
                    db=db,
                    user_lang=user_lang,
                )

        elif request.action == "complete":
            # Valet: deliver_to_service_center must not complete until body check is approved
            step_to_complete = await service._get_step(booking_id, step_id)
            if step_to_complete.step_name == "deliver_to_service_center":
                try:
                    async with httpx.AsyncClient() as client:
                        url = f"{BOOKING_ENGAGEMENT_BASE_URL}/dispatches/bookings/{booking_id}/body-check-status"
                        resp = await client.get(
                            url,
                            headers={"Authorization": authorization}
                            if authorization
                            else {},
                            timeout=5.0,
                        )
                        if resp.status_code != 200:
                            raise HTTPException(
                                status_code=status.HTTP_400_BAD_REQUEST,
                                detail=(
                                    "Cannot verify body check status. "
                                    "Please ensure the customer has approved the body check before completing delivery."
                                ),
                            )
                        data = resp.json()
                        body_status = data.get("data", {}).get(
                            "body_check_approval_status"
                        ) or data.get("body_check_approval_status")
                        if body_status != "approved":
                            raise HTTPException(
                                status_code=status.HTTP_400_BAD_REQUEST,
                                detail=(
                                    "Cannot complete Deliver to Service Center: "
                                    "body check must be approved by the customer first."
                                ),
                            )
                except HTTPException:
                    raise
                except Exception as e:
                    logger.warning(
                        f"[update_step] Error checking body check before completing deliver_to_service_center for {booking_id}: {e}"
                    )
                    raise HTTPException(
                        status_code=status.HTTP_400_BAD_REQUEST,
                        detail=(
                            "Cannot verify body check status. "
                            "Please ensure the customer has approved the body check before completing delivery."
                        ),
                    )

            step = await service.complete_step(
                booking_id=booking_id,
                step_id=step_id,
                actor_id=actor_id,
                actor_role=actor_role,
                metadata=metadata,
                authorization=authorization,
            )

            # When driver completes payment_collection, record COD in booking-engagement + finance (for transactions)
            if step.step_name == "payment_collection" and authorization:
                try:
                    async with httpx.AsyncClient(timeout=10.0) as client:
                        r = await client.post(
                            f"{BOOKING_ENGAGEMENT_BASE_URL}/bookings/{booking_id}/record-cod-collected",
                            headers={"Authorization": authorization},
                        )
                        if r.status_code in (200, 201):
                            logger.info(
                                f"Recorded COD collected for booking {booking_id}"
                            )
                        else:
                            logger.warning(
                                f"record-cod-collected returned {r.status_code} for booking {booking_id}: {r.text}"
                            )
                except Exception as e:
                    logger.warning(
                        f"Failed to record COD collected for booking {booking_id}: {e}"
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
            await raise_translated_error(
                "OPS_I004", user_lang, status.HTTP_400_BAD_REQUEST
            )

        # Fetch body check approval status from booking-engagement for dynamic display name
        # This is critical: even if step is "completed", if photos are "submitted" (waiting approval),
        # the display name should show "Pending Approval" instead of "Car Checked"
        body_check_approval_status = None
        try:
            async with httpx.AsyncClient() as client:
                url = f"{BOOKING_ENGAGEMENT_BASE_URL}/dispatches/bookings/{booking_id}/body-check-status"
                logger.info(
                    f"[update_step] Fetching body check status from: {url}, step_status={step.status}, step_name={step.step_name}"
                )
                logger.info(
                    f"[update_step] Authorization header present: {bool(authorization)}, header length: {len(authorization) if authorization else 0}"
                )
                response = await client.get(
                    url, headers={"Authorization": authorization}, timeout=5.0
                )
                logger.info(
                    f"[update_step] Body check status response: status={response.status_code}, body={response.text[:200]}"
                )
                if response.status_code == 200:
                    data = response.json()
                    # Handle both wrapped and direct response formats
                    if "data" in data:
                        body_check_approval_status = data["data"].get(
                            "body_check_approval_status"
                        )
                    else:
                        body_check_approval_status = data.get(
                            "body_check_approval_status"
                        )
                    logger.info(
                        f"[update_step] Extracted body_check_approval_status: {body_check_approval_status}, step_name={step.step_name}, step_status={step.status}"
                    )
                else:
                    logger.warning(
                        f"[update_step] Failed to fetch body check status: HTTP {response.status_code}"
                    )
        except Exception as e:
            logger.warning(
                f"Failed to fetch body check approval status for booking {booking_id}: {e}",
                exc_info=True,
            )

        return StepResponse(
            step_id=step.step_id,
            booking_id=step.booking_id,
            service_type=step.service_type,
            step_name=step.step_name,
            step_display_name=get_dynamic_display_name(
                step.step_name,
                step.status,
                body_check_approval_status,
                step.step_display_name,
                step.service_type,
            ),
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
            actor=step.actor or "driver",  # Default to "driver" if not set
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
    user_auth: tuple = Depends(get_current_user_with_auth),
    user_lang: str = Depends(get_user_language),
):
    """Update step metadata."""
    current_user, authorization = user_auth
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

        # Fetch body check approval status from booking-engagement for dynamic display name
        # This is critical: even if step is "completed", if photos are "submitted" (waiting approval),
        # the display name should show "Pending Approval" instead of "Car Checked"
        body_check_approval_status = None
        try:
            async with httpx.AsyncClient() as client:
                url = f"{BOOKING_ENGAGEMENT_BASE_URL}/dispatches/bookings/{booking_id}/body-check-status"
                logger.info(
                    f"[update_step_metadata] Fetching body check status from: {url}, step_status={step.status}, step_name={step.step_name}"
                )
                logger.info(
                    f"[update_step_metadata] Authorization header present: {bool(authorization)}, header length: {len(authorization) if authorization else 0}"
                )
                response = await client.get(
                    url, headers={"Authorization": authorization}, timeout=5.0
                )
                logger.info(
                    f"[update_step_metadata] Body check status response: status={response.status_code}, body={response.text[:200]}"
                )
                if response.status_code == 200:
                    data = response.json()
                    # Handle both wrapped and direct response formats
                    if "data" in data:
                        body_check_approval_status = data["data"].get(
                            "body_check_approval_status"
                        )
                    else:
                        body_check_approval_status = data.get(
                            "body_check_approval_status"
                        )
                    logger.info(
                        f"[update_step_metadata] Extracted body_check_approval_status: {body_check_approval_status}, step_name={step.step_name}, step_status={step.status}"
                    )
                else:
                    logger.warning(
                        f"[update_step_metadata] Failed to fetch body check status: HTTP {response.status_code}"
                    )
        except Exception as e:
            logger.warning(
                f"Failed to fetch body check approval status for booking {booking_id}: {e}",
                exc_info=True,
            )

        return StepResponse(
            step_id=step.step_id,
            booking_id=step.booking_id,
            service_type=step.service_type,
            step_name=step.step_name,
            step_display_name=get_dynamic_display_name(
                step.step_name,
                step.status,
                body_check_approval_status,
                step.step_display_name,
                step.service_type,
            ),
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
            actor=step.actor or "driver",  # Default to "driver" if not set
        )

    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))


def _convert_fee_item(item: dict):
    """Convert item dict to FeeBreakdownItem (service or part)."""
    item_type = item.get("type", "service")
    if item_type == "part":
        return PartFeeItem(**item)
    addons_data = item.get("addons", [])
    addons = [AddonFeeItem(**addon) for addon in addons_data] if addons_data else []
    service_data = {**item, "addons": addons}
    if item_type != "service":
        service_data["type"] = "service"
    return ServiceFeeItem(**service_data)


@router.post(
    "/bookings/batch/fee-details",
    response_model=BatchFeeDetailsResponse,
    summary="Get fee details for multiple bookings (batch)",
    description="Get unified fee details for payment collection for multiple bookings. Same as single fee-details per booking. Returns success per booking and failed list for any that could not be fetched.",
)
async def get_batch_fee_details(
    request: BatchFeeDetailsRequest,
    db: AsyncSession = Depends(get_db),
    user_auth: tuple = Depends(get_current_user_with_auth),
    user_lang: str = Depends(get_user_language),
):
    """
    Get fee details for multiple bookings.

    For each booking_id, returns the same structure as GET /bookings/{booking_id}/fee-details.
    Use this to show fee breakdown for batch payment (e.g. company paying for multiple bookings).
    """
    current_user, authorization = user_auth
    fee_service = get_fee_service(db=db)
    fee_details_list = []
    failed_list = []

    for booking_id in request.booking_ids:
        try:
            fd = await fee_service.get_fee_details(
                booking_id=booking_id, authorization=authorization
            )
            fee_details_list.append(
                FeeDetailsResponse(
                    booking_id=fd["booking_id"],
                    quotation_id=fd.get("quotation_id"),
                    price_mode=fd["price_mode"],
                    fee_breakdown=[
                        _convert_fee_item(item) for item in fd["fee_breakdown"]
                    ],
                    subtotal=fd["subtotal"],
                    total=fd["total"],
                    currency=fd.get("currency", "IQD"),
                    is_express=fd.get("is_express"),
                    express_surcharge_amount=fd.get("express_surcharge_amount"),
                    round_off_amount=fd.get("round_off_amount"),
                    total_explanation=fd.get("total_explanation"),
                )
            )
        except (ValueError, Exception) as e:
            logger.warning(
                "Failed to fetch fee details for booking %s: %s",
                booking_id,
                str(e),
            )
            failed_list.append(
                BatchFeeDetailsFailedItem(booking_id=booking_id, error=str(e))
            )

    return BatchFeeDetailsResponse(
        fee_details=fee_details_list,
        failed=failed_list,
    )


@router.get(
    "/bookings/{booking_id}/fee-details",
    response_model=FeeDetailsResponse,
    summary="Get fee details for payment collection",
    description="Get unified fee details for driver payment collection. Handles both show_price (fixed) and contact_call_centre (quote-based) scenarios. Only works for cash/COD payments.",
)
async def get_fee_details(
    booking_id: UUID,
    db: AsyncSession = Depends(get_db),
    user_auth: tuple = Depends(get_current_user_with_auth),
    user_lang: str = Depends(get_user_language),
):
    """
    Get fee details for a booking.

    This endpoint provides a unified fee breakdown for driver payment collection.
    It handles two scenarios:
    1. show_price: Returns fixed price breakdown from booking
    2. contact_call_centre: Returns quote details from quotation

    The endpoint:
    - Fetches booking details
    - Checks if quotation_id exists
    - If yes, fetches quotation details and builds breakdown
    - If no, uses booking's fixed price fields
    - Returns unified format with fee breakdown, subtotal, and total

    Only works for cash/COD payment methods.
    """
    current_user, authorization = user_auth
    fee_service = get_fee_service(db=db)

    try:
        fee_details = await fee_service.get_fee_details(
            booking_id=booking_id, authorization=authorization
        )

        return FeeDetailsResponse(
            booking_id=fee_details["booking_id"],
            quotation_id=fee_details.get("quotation_id"),
            price_mode=fee_details["price_mode"],
            fee_breakdown=[
                _convert_fee_item(item) for item in fee_details["fee_breakdown"]
            ],
            subtotal=fee_details["subtotal"],
            total=fee_details["total"],
            currency=fee_details.get("currency", "IQD"),
            is_express=fee_details.get("is_express"),
            express_surcharge_amount=fee_details.get("express_surcharge_amount"),
            round_off_amount=fee_details.get("round_off_amount"),
            total_explanation=fee_details.get("total_explanation"),
        )

    except ValueError as e:
        logger.error(f"Error fetching fee details for booking {booking_id}: {e}")
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    except Exception as e:
        logger.error(
            f"Unexpected error fetching fee details for booking {booking_id}: {e}",
            exc_info=True,
        )
        await raise_translated_error(
            "OPS_E003", user_lang, status.HTTP_500_INTERNAL_SERVER_ERROR
        )


@router.post(
    "/bookings/{booking_id}/report-customer-availability",
    response_model=ReportCustomerAvailabilityResponse,
    summary="Report customer availability at location",
    description="Driver reports whether customer is available at the location. If customer is not available, emits CUSTOMER_NOT_AVAILABLE event to customer and admin.",
)
async def report_customer_availability(
    booking_id: UUID,
    request: ReportCustomerAvailabilityRequest,
    db: AsyncSession = Depends(get_db),
    user_auth: tuple = Depends(get_current_user_with_auth),
    user_lang: str = Depends(get_user_language),
):
    """
    Report customer availability status.

    When driver arrives at location and checks customer availability:
    - If customer is available: Returns success (no event needed)
    - If customer is not available: Emits CUSTOMER_NOT_AVAILABLE event to customer and admin

    The event includes:
    - Booking reference ID
    - Driver ID
    - Location coordinates (from booking pickup location)
    - Notes, wait time, contact attempts
    - Recommended next action
    """
    current_user, authorization = user_auth
    driver_id = UUID(current_user.get("sub"))
    actor_role = get_actor_role(current_user)

    # Verify user is a driver
    if actor_role not in [ActorRole.DRIVER, ActorRole.TECHNICIAN, ActorRole.TOW_DRIVER]:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only drivers can report customer availability",
        )

    try:
        # Fetch booking details from booking-engagement service
        async with httpx.AsyncClient(timeout=10.0) as client:
            booking_url = f"{BOOKING_ENGAGEMENT_BASE_URL}/bookings/{booking_id}"
            booking_response = await client.get(
                booking_url,
                headers={"Authorization": authorization} if authorization else {},
                timeout=5.0,
            )

            if booking_response.status_code != 200:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Booking {booking_id} not found",
                )

            booking_data = booking_response.json()
            if "data" in booking_data:
                booking_data = booking_data["data"]

            reference_id = booking_data.get("reference_id", "")
            # Booking-engagement detailed response has user_id inside user object, not at top level
            user_id = booking_data.get("user_id") or (
                booking_data.get("user") or {}
            ).get("user_id")
            if not user_id:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Booking missing user_id",
                )

            # Get location coordinates from booking
            # Try pickup_location first, then fallback to coordinates fields
            location_coords = None
            pickup_location = booking_data.get("pickup_location")
            if pickup_location:
                if isinstance(pickup_location, dict):
                    lat = pickup_location.get("latitude") or pickup_location.get("lat")
                    lng = pickup_location.get("longitude") or pickup_location.get("lng")
                    if lat is not None and lng is not None:
                        location_coords = LocationCoordinates(
                            latitude=lat, longitude=lng
                        )
                elif hasattr(pickup_location, "latitude") and hasattr(
                    pickup_location, "longitude"
                ):
                    location_coords = LocationCoordinates(
                        latitude=pickup_location.latitude,
                        longitude=pickup_location.longitude,
                    )

            # Fallback to direct coordinates fields
            if not location_coords:
                lat = booking_data.get("pickup_latitude") or booking_data.get(
                    "latitude"
                )
                lng = booking_data.get("pickup_longitude") or booking_data.get(
                    "longitude"
                )
                if lat is not None and lng is not None:
                    location_coords = LocationCoordinates(latitude=lat, longitude=lng)

            # If still no coordinates, try to get from latest location update
            if not location_coords:
                try:
                    from app.services.location_service import LocationService

                    location_service = LocationService(db)
                    latest_location = await location_service.get_latest_location(
                        booking_id
                    )
                    if latest_location and latest_location.current_location:
                        loc = latest_location.current_location
                        location_coords = LocationCoordinates(
                            latitude=loc.get("latitude", 0.0),
                            longitude=loc.get("longitude", 0.0),
                        )
                except Exception as e:
                    logger.warning(
                        f"Could not fetch location from location service: {e}"
                    )

            # Default to (0, 0) if still no coordinates (shouldn't happen in practice)
            if not location_coords:
                logger.warning(
                    f"No location coordinates found for booking {booking_id}, using default"
                )
                location_coords = LocationCoordinates(latitude=0.0, longitude=0.0)

        # If customer is available, just return success (no event needed)
        if request.is_available:
            return ReportCustomerAvailabilityResponse(
                success=True,
                message="Customer availability reported successfully",
                event_emitted=False,
            )

        # Customer is not available - emit CUSTOMER_NOT_AVAILABLE event
        # Override default admin-only behavior to include customer room
        target_rooms = [
            f"booking:{booking_id}:customer",  # Customer needs to know
            "admin:dashboard:bookings",  # Admin needs to know
        ]

        # Add company room if booking has company_id
        company_id = booking_data.get("company_id")
        if company_id:
            try:
                company_uuid = (
                    UUID(company_id) if isinstance(company_id, str) else company_id
                )
                target_rooms.append(f"company:{company_uuid}:bookings")
            except (ValueError, TypeError):
                logger.warning(f"Invalid company_id format: {company_id}")

        # Emit the event
        event_success = await publish_event(
            event_type=EventType.CUSTOMER_NOT_AVAILABLE,
            booking_id=booking_id,
            actor_id=driver_id,
            actor_role=actor_role,
            data={
                "reference_id": reference_id,
                "driver_id": str(driver_id),
                "location": {
                    "latitude": location_coords.latitude,
                    "longitude": location_coords.longitude,
                },
                "reported_at": datetime.now(timezone.utc).isoformat(),
                "wait_time_minutes": request.wait_time_minutes,
                "contact_attempts": request.contact_attempts,
                "notes": request.note,
                "next_action": request.next_action,
            },
            target_rooms=target_rooms,
        )

        if not event_success:
            logger.error(
                f"Failed to emit CUSTOMER_NOT_AVAILABLE event for booking {booking_id}"
            )

        return ReportCustomerAvailabilityResponse(
            success=True,
            message="Customer not available reported. Event sent to customer and admin.",
            event_emitted=True,
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.error(
            f"Error reporting customer availability for booking {booking_id}: {e}",
            exc_info=True,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to report customer availability: {str(e)}",
        )
