"""
Driver step service implementing state machine logic for different service types.
"""

import logging
from datetime import datetime, timezone
from typing import Optional
from uuid import UUID
import asyncio
from sqlalchemy import select, and_
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.driver_steps import (
    DriverStep,
    ServiceType,
    StepStatus,
    get_steps_for_service,
)
from app.models.approvals import ApprovalRequest, ApprovalStatus, ApprovalType
from app.events import (
    EventType,
    ActorRole,
    publish_event,
    determine_target_rooms,
)

logger = logging.getLogger(__name__)


class StepService:
    """
    Service for managing driver workflow steps.

    Handles:
    - Initializing steps for a booking
    - Transitioning between steps
    - Validating step transitions
    - Publishing step update events
    """

    def __init__(self, db: AsyncSession):
        self.db = db

    async def initialize_steps(
        self,
        booking_id: UUID,
        service_type: ServiceType,
        driver_id: UUID,
        price_mode: str = "show_price",
        payment_method: Optional[str] = None,
    ) -> list[DriverStep]:
        """
        Initialize all steps for a booking based on service type.

        Args:
            booking_id: The booking ID
            service_type: Type of service (routing_option based)
            driver_id: Assigned driver/technician ID
            price_mode: "show_price" or "contact_call_centre" (affects quotation steps)
            payment_method: Payment method (cod, online, etc). If not cod, payment_collection is excluded

        Returns:
            List of created DriverStep records
        """
        # Get steps with dynamic quotation insertion based on price_mode and payment filtering
        steps_config = get_steps_for_service(service_type, price_mode, payment_method)

        if not steps_config:
            raise ValueError(f"Unknown service type: {service_type}")

        # Check which steps already exist
        existing_result = await self.db.execute(
            select(DriverStep).where(DriverStep.booking_id == booking_id)
        )
        existing_steps = existing_result.scalars().all()
        existing_step_names = {step.step_name for step in existing_steps}

        # If drive_to_location exists, skip it (it was created on accept)
        # Create remaining steps
        created_steps = []
        for step_config in steps_config:
            # Skip if this step already exists
            if step_config["name"] in existing_step_names:
                logger.debug(f"Step {step_config['name']} already exists, skipping")
                continue
            step = DriverStep(
                booking_id=booking_id,
                service_type=service_type.value,
                step_name=step_config["name"],
                step_display_name=step_config["display_name"],
                step_order=step_config["order"],
                status=StepStatus.PENDING.value,
                driver_id=driver_id,
                actor=step_config.get("actor"),
                step_data={
                    "requires_approval": step_config.get("requires_approval", False)
                },
            )
            self.db.add(step)
            created_steps.append(step)

        await self.db.commit()

        # Refresh to get generated IDs
        for step in created_steps:
            await self.db.refresh(step)

        logger.info(f"Initialized {len(created_steps)} steps for booking {booking_id}")
        return created_steps

    async def initialize_drive_step(
        self,
        booking_id: UUID,
        service_type: ServiceType,
        driver_id: UUID,
        price_mode: str = "show_price",
        payment_method: Optional[str] = None,
    ) -> list[DriverStep]:
        """
        Initialize ALL workflow steps when driver STARTS the dispatch.

        The first step (driver_on_the_way or drive_to_location) is set to IN_PROGRESS (auto-started),
        while all other steps are set to PENDING.

        This ensures:
        - Driver sees the complete workflow when they start
        - Customer sees "van on the way" status
        - If driver rejects after accepting, no steps are created

        Args:
            booking_id: The booking ID
            service_type: Type of service (routing_option based)
            driver_id: Assigned driver ID
            price_mode: "show_price" or "contact_call_centre"
            payment_method: Payment method (cod, online, etc). If not cod, payment_collection is excluded

        Returns:
            List of all created DriverStep records
        """
        # Check if steps already exist
        existing_result = await self.db.execute(
            select(DriverStep).where(DriverStep.booking_id == booking_id)
        )
        existing_steps = existing_result.scalars().all()

        if existing_steps:
            logger.info(
                f"Steps already exist for booking {booking_id}, returning existing"
            )
            return list(existing_steps)

        # Get all steps config for this service type with dynamic quotation steps and payment filtering
        steps_config = get_steps_for_service(service_type, price_mode, payment_method)

        if not steps_config:
            raise ValueError(f"Unknown service type: {service_type}")

        # Create ALL steps
        created_steps = []
        first_action_step: DriverStep | None = None

        # Determine which step should start as IN_PROGRESS
        # For quotation-based services, skip quotation steps (they are handled separately)
        # For others, the first driver/customer action step starts
        first_action_step_names = [
            "drive_to_location",
            "driver_on_the_way",
            "customer_on_the_way",
        ]

        for step_config in steps_config:
            # Set first action step to IN_PROGRESS, others to PENDING
            # Skip quotation steps (they remain PENDING until admin acts)
            is_first_action_step = (
                step_config["name"] in first_action_step_names
                and first_action_step is None
            )
            step_status = (
                StepStatus.IN_PROGRESS.value
                if is_first_action_step
                else StepStatus.PENDING.value
            )

            step = DriverStep(
                booking_id=booking_id,
                service_type=service_type.value,
                step_name=step_config["name"],
                step_display_name=step_config["display_name"],
                step_order=step_config["order"],
                status=step_status,
                driver_id=driver_id,
                actor=step_config.get("actor"),
                step_data={
                    "requires_approval": step_config.get("requires_approval", False)
                },
            )
            self.db.add(step)
            created_steps.append(step)

            if is_first_action_step:
                first_action_step = step

        await self.db.commit()

        # Refresh all steps to get generated IDs
        for step in created_steps:
            await self.db.refresh(step)

        logger.info(
            f"Initialized all {len(created_steps)} steps for booking {booking_id}, "
            f"first action step set to IN_PROGRESS: {first_action_step.step_name if first_action_step else 'None'}"
        )

        # Publish step updated event for the first action step
        if first_action_step:
            # Fetch company_id from booking
            company_id = await self._get_booking_company_id(booking_id)
            logger.info(f"Company ID for drive step event: {company_id}")

            await publish_event(
                event_type=EventType.DRIVER_STEP_UPDATED,
                booking_id=booking_id,
                actor_id=driver_id,
                actor_role=ActorRole.DRIVER,
                data={
                    "step_id": str(first_action_step.step_id),
                    "step_name": first_action_step.step_name,
                    "step_display_name": first_action_step.step_display_name,
                    "status": first_action_step.status,
                    "step_order": first_action_step.step_order,
                },
                target_rooms=await determine_target_rooms(
                    booking_id=booking_id,
                    event_type=EventType.DRIVER_STEP_UPDATED,
                    include_admin=True,
                    company_id=company_id,
                ),
            )

        return created_steps

    async def initialize_steps_pending(
        self,
        booking_id: UUID,
        service_type: ServiceType,
        driver_id: UUID,
        price_mode: str = "show_price",
        payment_method: Optional[str] = None,
    ) -> list[DriverStep]:
        """
        Initialize ALL workflow steps as PENDING for scheduled bookings.

        This allows driver to see the full workflow before starting.
        Driver will click on first action step to start the dispatch.

        Args:
            booking_id: The booking ID
            service_type: Type of service (routing_option based)
            driver_id: Assigned driver ID
            price_mode: "show_price" or "contact_call_centre"
            payment_method: Payment method (cod, online, etc). If not cod, payment_collection is excluded

        Returns:
            List of all created DriverStep records (all PENDING)
        """
        # Check if steps already exist
        existing_result = await self.db.execute(
            select(DriverStep).where(DriverStep.booking_id == booking_id)
        )
        existing_steps = existing_result.scalars().all()

        if existing_steps:
            logger.info(
                f"Steps already exist for booking {booking_id}, returning existing"
            )
            return list(existing_steps)

        # Get all steps config for this service type with dynamic quotation steps and payment filtering
        steps_config = get_steps_for_service(service_type, price_mode, payment_method)

        if not steps_config:
            raise ValueError(f"Unknown service type: {service_type}")

        # Create ALL steps as PENDING
        created_steps = []
        for step_config in steps_config:
            step = DriverStep(
                booking_id=booking_id,
                service_type=service_type.value,
                step_name=step_config["name"],
                step_display_name=step_config["display_name"],
                step_order=step_config["order"],
                status=StepStatus.PENDING.value,  # All PENDING
                driver_id=driver_id,
                actor=step_config.get("actor"),
                step_data={
                    "requires_approval": step_config.get("requires_approval", False)
                },
            )
            self.db.add(step)
            created_steps.append(step)

        await self.db.commit()

        # Refresh all steps to get generated IDs
        for step in created_steps:
            await self.db.refresh(step)

        logger.info(
            f"Initialized all {len(created_steps)} PENDING steps for booking {booking_id}"
        )

        return created_steps

    async def get_steps(self, booking_id: UUID) -> list[DriverStep]:
        """Get all steps for a booking ordered by step_order."""
        result = await self.db.execute(
            select(DriverStep)
            .where(DriverStep.booking_id == booking_id)
            .order_by(DriverStep.step_order)
        )
        return list(result.scalars().all())

    async def get_current_step(self, booking_id: UUID) -> Optional[DriverStep]:
        """
        Get the current active step for a booking.

        Returns the first step that is 'in_progress', or the first 'pending' step
        if no step is in progress.
        """
        steps = await self.get_steps(booking_id)

        # Find in_progress step
        for step in steps:
            if step.status == StepStatus.IN_PROGRESS.value:
                return step

        # Find first pending step
        for step in steps:
            if step.status == StepStatus.PENDING.value:
                return step

        return None

    async def start_step(
        self,
        booking_id: UUID,
        step_id: UUID,
        actor_id: UUID,
        actor_role: ActorRole,
        metadata: Optional[dict] = None,
        skip_event: bool = False,
    ) -> DriverStep:
        """
        Start a step (transition from pending to in_progress).

        Args:
            booking_id: The booking ID
            step_id: The step ID to start
            actor_id: User starting the step
            actor_role: Role of the actor
            metadata: Optional step metadata
            skip_event: If True, skip publishing driver.step_updated event
                       (useful when a more significant event like service.started will be emitted)

        Returns:
            Updated DriverStep
        """
        step = await self._get_step(booking_id, step_id)

        # Validate transition
        if step.status != StepStatus.PENDING.value:
            raise ValueError(f"Cannot start step in status: {step.status}")

        # Special validation for fix_car: must have check_car completed first (if check_car exists)
        if step.step_name == "fix_car":
            check_car_step = await self.db.execute(
                select(DriverStep).where(
                    and_(
                        DriverStep.booking_id == booking_id,
                        DriverStep.step_name == "check_car",
                    )
                )
            )
            check_car = check_car_step.scalars().first()
            if check_car:
                # If check_car exists, it must be completed before fix_car can start
                if check_car.status != StepStatus.COMPLETED.value:
                    raise ValueError(
                        "Cannot start fix_car step: body checking (check_car) must be completed first"
                    )
                logger.info(
                    f"fix_car step validation passed: check_car is completed for booking {booking_id}"
                )
            else:
                # If check_car doesn't exist for this service type, log a warning but allow it
                logger.warning(
                    f"fix_car step started without check_car step for booking {booking_id} "
                    f"(service type may not include body checking)"
                )

            # For valet bookings: Check if inspection approval was rejected
            # If inspection approval is rejected, driver cannot start fix_car step
            inspect_car_step = await self.db.execute(
                select(DriverStep).where(
                    and_(
                        DriverStep.booking_id == booking_id,
                        DriverStep.step_name == "inspect_car",
                    )
                )
            )
            inspect_car = inspect_car_step.scalars().first()

            if inspect_car:
                # This is a valet booking with inspection step
                # Check if there's a rejected price approval
                approval_result = await self.db.execute(
                    select(ApprovalRequest)
                    .where(
                        and_(
                            ApprovalRequest.booking_id == booking_id,
                            ApprovalRequest.approval_type.in_(
                                [
                                    ApprovalType.PRICE_DECLARATION.value,
                                    ApprovalType.ADDITIONAL_PRICE.value,
                                ]
                            ),
                            ApprovalRequest.status == ApprovalStatus.REJECTED.value,
                        )
                    )
                    .order_by(ApprovalRequest.created_at.desc())
                )
                rejected_approval = approval_result.scalars().first()

                if rejected_approval:
                    logger.warning(
                        f"Cannot start fix_car step: inspection approval was rejected for booking {booking_id}"
                    )
                    raise ValueError(
                        "Cannot start fix_car step: customer rejected the service pricing. "
                        "The fix car step is skipped for this booking."
                    )

        # Ensure previous steps are completed
        previous_steps = await self.db.execute(
            select(DriverStep).where(
                and_(
                    DriverStep.booking_id == booking_id,
                    DriverStep.step_order < step.step_order,
                )
            )
        )
        for prev_step in previous_steps.scalars():
            if prev_step.status not in (
                StepStatus.COMPLETED.value,
                StepStatus.SKIPPED.value,
            ):
                raise ValueError(
                    f"Previous step '{prev_step.step_name}' must be completed first"
                )

        # Update step
        previous_status = step.status
        step.status = StepStatus.IN_PROGRESS.value
        step.started_at = datetime.now(timezone.utc)
        if metadata:
            step.step_data = {**(step.step_data or {}), **metadata}

        await self.db.commit()
        await self.db.refresh(step)

        # Publish event (unless skipped)
        if not skip_event:
            await self._publish_step_event(
                step=step,
                previous_status=previous_status,
                actor_id=actor_id,
                actor_role=actor_role,
            )

        logger.info(f"Started step {step.step_name} for booking {booking_id}")

        # Send SMS notification for driver en route
        if step.step_name == "drive_to_location":
            await self._send_driver_en_route_sms(booking_id)

        return step

    async def complete_step(
        self,
        booking_id: UUID,
        step_id: UUID,
        actor_id: UUID,
        actor_role: ActorRole,
        metadata: Optional[dict] = None,
        authorization: Optional[str] = None,
        customer_received_at: Optional[datetime] = None,
        dispatch_id: Optional[UUID] = None,
    ) -> DriverStep:
        """
        Complete a step (transition from pending/in_progress to completed).

        Starting a step is optional. If the step was still pending, it will be
        marked as started before being completed.

        Args:
            booking_id: The booking ID
            step_id: The step ID to complete
            actor_id: User completing the step
            actor_role: Role of the actor
            metadata: Optional step metadata (images, notes, etc.)

        Returns:
            Updated DriverStep
        """
        step = await self._get_step(booking_id, step_id)

        # Validate transition
        if step.status not in (
            StepStatus.IN_PROGRESS.value,
            StepStatus.PENDING.value,
        ):
            raise ValueError(f"Cannot complete step in status: {step.status}")

        # Check if car_delivered_confirmation step requires customer approval
        if step.step_name == "car_delivered_confirmation":
            # Check if customer has confirmed receipt
            if customer_received_at is not None:
                # Use provided customer_received_at (from internal endpoint call)
                logger.info(
                    f"Using provided customer_received_at for booking {booking_id}: {customer_received_at}"
                )
            else:
                # Fall back to HTTP call to verify customer receipt
                import httpx
                from app.core.config import BOOKING_ENGAGEMENT_BASE_URL

                try:
                    async with httpx.AsyncClient() as client:
                        dispatch_url = f"{BOOKING_ENGAGEMENT_BASE_URL}/dispatches/booking/{booking_id}"
                        headers = (
                            {"Authorization": authorization} if authorization else {}
                        )

                        logger.info(
                            f"Checking customer receipt for booking {booking_id}, "
                            f"has_authorization={bool(authorization)}, url={dispatch_url}"
                        )

                        response = await client.get(
                            dispatch_url, headers=headers, timeout=5.0
                        )

                        if response.status_code == 200:
                            response_data = response.json()
                            if "data" in response_data:
                                response_data = response_data["data"]

                            # The endpoint returns a list of dispatches, get the most recent active one
                            dispatches = response_data.get("dispatches", [])
                            if not dispatches:
                                raise ValueError(
                                    "No dispatch found for this booking. Cannot verify customer receipt."
                                )

                            # Get the most recent dispatch (they're ordered by created_at desc)
                            current_dispatch = dispatches[0]

                            # Debug: Log what we received
                            customer_received_at_str = current_dispatch.get(
                                "customer_received_at"
                            )
                            logger.info(
                                f"Dispatch data for booking {booking_id}: "
                                f"dispatch_id={current_dispatch.get('dispatch_id')}, "
                                f"customer_received_at={customer_received_at_str}"
                            )

                            # Check if customer has confirmed receipt
                            if not customer_received_at_str:
                                raise ValueError(
                                    "Cannot complete delivery: Customer has not confirmed receiving the car yet. Please ask the customer to confirm receipt first."
                                )
                        else:
                            # If we can't verify, don't allow completion
                            logger.error(
                                f"Failed to fetch dispatch for booking {booking_id}: {response.status_code} - {response.text}"
                            )
                            raise ValueError(
                                f"Cannot verify customer receipt status (Error {response.status_code}). Please contact support."
                            )
                except httpx.HTTPError as e:
                    logger.error(
                        f"HTTP error checking customer approval for booking {booking_id}: {e}"
                    )
                    raise ValueError(
                        "Network error while verifying customer receipt. Please check your connection and try again."
                    )
                except ValueError:
                    # Re-raise ValueError (validation errors)
                    raise

        # Check if step requires approval and has pending approval
        if step.step_data and step.step_data.get("requires_approval"):
            # Check for pending approval
            from app.models.approvals import ApprovalRequest, ApprovalStatus

            pending_approval = await self.db.execute(
                select(ApprovalRequest).where(
                    and_(
                        ApprovalRequest.step_id == step_id,
                        ApprovalRequest.status == ApprovalStatus.PENDING.value,
                    )
                )
            )
            if pending_approval.scalars().first():
                raise ValueError(
                    "Step has pending approval - cannot complete until approved"
                )

        # Update step
        previous_status = step.status
        # If the step was never started, set started_at now to keep timeline consistent
        if step.status == StepStatus.PENDING.value and not step.started_at:
            step.started_at = datetime.now(timezone.utc)
        step.status = StepStatus.COMPLETED.value
        step.completed_at = datetime.now(timezone.utc)
        if metadata:
            step.step_data = {**(step.step_data or {}), **metadata}

        await self.db.commit()
        await self.db.refresh(step)

        # Get next step info
        next_step = await self._get_next_step(booking_id, step.step_order)

        # When driver completes return_vehicle and next step is payment_collection but payment is not COD
        # (customer already paid online), auto-complete payment_collection so the workflow advances.
        # The last step (car_delivered_confirmation) and dispatch complete only when customer triggers "car received".
        if (
            step.step_name == "return_vehicle"
            and next_step
            and next_step.step_name == "payment_collection"
            and authorization
        ):
            payment_method = await self._fetch_payment_method_from_dispatch(
                booking_id, authorization
            )
            if payment_method and str(payment_method).lower() != "cod":
                payment_step = next_step
                prev_payment_status = payment_step.status
                payment_step.status = StepStatus.COMPLETED.value
                if not payment_step.started_at:
                    payment_step.started_at = datetime.now(timezone.utc)
                payment_step.completed_at = datetime.now(timezone.utc)
                payment_step.step_data = {
                    **(payment_step.step_data or {}),
                    "auto_completed_reason": "Customer already paid online (non-COD)",
                }
                await self.db.commit()
                await self.db.refresh(payment_step)
                await self._publish_step_event(
                    step=payment_step,
                    previous_status=prev_payment_status,
                    actor_id=actor_id,
                    actor_role=actor_role,
                )
                logger.info(
                    f"Auto-completed payment_collection for booking {booking_id} (payment_method={payment_method})"
                )
                next_step = await self._get_next_step(
                    booking_id, payment_step.step_order
                )

        # Publish event
        await self._publish_step_event(
            step=step,
            previous_status=previous_status,
            actor_id=actor_id,
            actor_role=actor_role,
            next_step_name=next_step.step_display_name if next_step else None,
        )

        logger.info(f"Completed step {step.step_name} for booking {booking_id}")

        # Send SMS notification for driver arrival
        if step.step_name == "drive_to_location":
            await self._send_driver_arrived_sms(booking_id)

        # Handle valet delivery to service center
        if step.step_name == "deliver_to_service_center":
            await self._handle_valet_delivery_to_sc(
                booking_id, authorization=authorization
            )

        # Automatically start the next step when available and still pending
        # Exceptions: some steps must be started manually by driver (do not auto-start)
        # car_delivered_confirmation: auto-start when return_vehicle completes (e.g. non-COD) so it shows in_progress; completion when customer triggers "car received".
        if next_step and next_step.status == StepStatus.PENDING.value:
            manual_start_steps = {
                "fix_car",
                "towing",
            }
            # Skip auto-start for manual steps
            if next_step.step_name in manual_start_steps:
                logger.info(
                    "Skipping auto-start for %s step - must be started manually",
                    next_step.step_name,
                )
            # For valet bookings, return_vehicle should only start when SC marks car as ready
            elif next_step.step_name == "return_vehicle":
                # Check if this is a valet booking and if car_ready_for_pickup is completed
                car_ready = await self._check_car_ready_for_pickup(booking_id)
                if car_ready is True:
                    # Car is ready (or not a valet booking) - proceed with auto-start
                    try:
                        await asyncio.sleep(0.2)
                        logger.info(
                            f"Auto-starting next step: {next_step.step_name} (order {next_step.step_order}) "
                            f"for booking {booking_id} (car ready or not valet booking)"
                        )
                        await self.start_step(
                            booking_id=booking_id,
                            step_id=next_step.step_id,
                            actor_id=actor_id,
                            actor_role=actor_role,
                        )
                    except ValueError as exc:
                        logger.warning(
                            "Failed to auto-start next step %s for booking %s: %s",
                            next_step.step_name,
                            booking_id,
                            exc,
                        )
                else:
                    # Car not ready yet (or error checking) - don't auto-start
                    # Be conservative: only auto-start when we're certain car is ready
                    logger.info(
                        f"Skipping auto-start for return_vehicle step - car not ready for pickup yet "
                        f"(or error checking) for booking {booking_id}. "
                        f"Car ready status: {car_ready}"
                    )
            else:
                try:
                    # Add a small delay before auto-starting next step to ensure
                    # the completion event is fully processed and delivered
                    await asyncio.sleep(0.2)

                    logger.info(
                        f"Auto-starting next step: {next_step.step_name} (order {next_step.step_order}) "
                        f"for booking {booking_id}"
                    )
                    await self.start_step(
                        booking_id=booking_id,
                        step_id=next_step.step_id,
                        actor_id=actor_id,
                        actor_role=actor_role,
                    )
                except ValueError as exc:  # pragma: no cover - defensive
                    logger.warning(
                        "Failed to auto-start next step %s for booking %s: %s",
                        next_step.step_name,
                        booking_id,
                        exc,
                    )
        elif next_step:
            logger.info(
                f"Next step {next_step.step_name} already started (status: {next_step.status})"
            )
        else:
            logger.info(f"No next step found - {step.step_name} is the final step")

        # Auto-complete dispatch when last step is completed
        if not next_step and step.status == StepStatus.COMPLETED.value:
            # This is the last step, check if all previous steps are completed
            all_steps = await self.db.execute(
                select(DriverStep)
                .where(DriverStep.booking_id == booking_id)
                .order_by(DriverStep.step_order)
            )
            all_steps_list = all_steps.scalars().all()

            # Check if all steps are completed or skipped
            all_completed = all(
                s.status in (StepStatus.COMPLETED.value, StepStatus.SKIPPED.value)
                for s in all_steps_list
            )

            if all_completed:
                # Auto-complete the dispatch
                import httpx
                from app.core.config import BOOKING_ENGAGEMENT_BASE_URL

                # Use provided dispatch_id if available, otherwise try to fetch it
                dispatch_id_to_complete = dispatch_id

                if not dispatch_id_to_complete:
                    # Fall back to fetching dispatch_id (requires proper authorization)
                    try:
                        headers = (
                            {"Authorization": authorization} if authorization else {}
                        )
                        async with httpx.AsyncClient() as client:
                            dispatch_url = f"{BOOKING_ENGAGEMENT_BASE_URL}/dispatches/booking/{booking_id}"
                            dispatch_response = await client.get(
                                dispatch_url, headers=headers, timeout=5.0
                            )

                            if dispatch_response.status_code == 200:
                                dispatch_data = dispatch_response.json()
                                # Handle wrapped response format
                                if "data" in dispatch_data:
                                    dispatch_data = dispatch_data["data"]

                                # The endpoint returns a list of dispatches, get the most recent active one
                                dispatches = dispatch_data.get("dispatches", [])
                                if dispatches:
                                    current_dispatch = dispatches[
                                        0
                                    ]  # First one is most recent
                                    dispatch_id_to_complete = current_dispatch.get(
                                        "dispatch_id"
                                    )
                            else:
                                logger.warning(
                                    f"Could not fetch dispatch_id for booking {booking_id}: "
                                    f"{dispatch_response.status_code} - {dispatch_response.text}"
                                )
                    except httpx.HTTPError as e:
                        logger.warning(
                            f"HTTP error fetching dispatch_id for booking {booking_id}: {e}"
                        )

                # Complete the dispatch if we have dispatch_id
                if dispatch_id_to_complete:
                    try:
                        headers = (
                            {"Authorization": authorization} if authorization else {}
                        )
                        async with httpx.AsyncClient() as client:
                            complete_url = f"{BOOKING_ENGAGEMENT_BASE_URL}/dispatches/{dispatch_id_to_complete}/complete"
                            response = await client.patch(
                                complete_url, headers=headers, timeout=10.0
                            )

                            if response.status_code in (200, 201):
                                logger.info(
                                    f"Auto-completed dispatch {dispatch_id_to_complete} for booking {booking_id} after last step completion"
                                )
                            else:
                                logger.error(
                                    f"Failed to auto-complete dispatch {dispatch_id_to_complete} for booking {booking_id}: "
                                    f"{response.status_code} - {response.text}"
                                )
                    except httpx.HTTPError as e:
                        logger.error(
                            f"HTTP error auto-completing dispatch {dispatch_id_to_complete} for booking {booking_id}: {e}"
                        )
                else:
                    logger.warning(
                        f"Could not auto-complete dispatch for booking {booking_id}: dispatch_id not available"
                    )

        return step

    async def skip_step(
        self,
        booking_id: UUID,
        step_id: UUID,
        actor_id: UUID,
        actor_role: ActorRole,
        reason: Optional[str] = None,
    ) -> DriverStep:
        """
        Skip a step (for optional steps or admin override).

        Args:
            booking_id: The booking ID
            step_id: The step ID to skip
            actor_id: User skipping the step
            actor_role: Role of the actor (usually admin)
            reason: Reason for skipping

        Returns:
            Updated DriverStep
        """
        step = await self._get_step(booking_id, step_id)

        # Validate transition
        if step.status not in (StepStatus.PENDING.value, StepStatus.IN_PROGRESS.value):
            raise ValueError(f"Cannot skip step in status: {step.status}")

        # Update step
        previous_status = step.status
        step.status = StepStatus.SKIPPED.value
        step.completed_at = datetime.now(timezone.utc)
        step.step_data = {
            **(step.step_data or {}),
            "skipped_reason": reason,
            "skipped_by": str(actor_id),
        }

        await self.db.commit()
        await self.db.refresh(step)

        # Publish event
        await self._publish_step_event(
            step=step,
            previous_status=previous_status,
            actor_id=actor_id,
            actor_role=actor_role,
        )

        logger.info(f"Skipped step {step.step_name} for booking {booking_id}")
        return step

    async def update_step_metadata(
        self,
        booking_id: UUID,
        step_id: UUID,
        metadata: dict,
        actor_id: UUID,
        actor_role: ActorRole,
    ) -> DriverStep:
        """
        Update step metadata without changing status.

        Used for adding images, notes, location data, etc.
        """
        step = await self._get_step(booking_id, step_id)

        step.step_data = {**(step.step_data or {}), **metadata}

        await self.db.commit()
        await self.db.refresh(step)

        logger.info(f"Updated metadata for step {step.step_name}")
        return step

    async def get_step_summary(self, booking_id: UUID) -> dict:
        """
        Get a summary of all steps for a booking.

        Returns:
            Dictionary with step summary information
        """
        steps = await self.get_steps(booking_id)

        if not steps:
            return {"status": "not_initialized", "steps": []}

        total = len(steps)
        completed = sum(1 for s in steps if s.status == StepStatus.COMPLETED.value)
        skipped = sum(1 for s in steps if s.status == StepStatus.SKIPPED.value)

        current_step = await self.get_current_step(booking_id)

        return {
            "status": "completed" if completed + skipped == total else "in_progress",
            "total_steps": total,
            "completed_steps": completed,
            "skipped_steps": skipped,
            "current_step": current_step.step_display_name if current_step else None,
            "current_step_order": current_step.step_order if current_step else None,
            "progress_percentage": round((completed + skipped) / total * 100, 1),
            "steps": [
                {
                    "step_id": str(s.step_id),
                    "name": s.step_name,
                    "display_name": s.step_display_name,
                    "order": s.step_order,
                    "status": s.status,
                    "started_at": s.started_at.isoformat() if s.started_at else None,
                    "completed_at": s.completed_at.isoformat()
                    if s.completed_at
                    else None,
                    "requires_approval": s.step_data.get("requires_approval", False)
                    if s.step_data
                    else False,
                }
                for s in steps
            ],
        }

    async def _get_step(self, booking_id: UUID, step_id: UUID) -> DriverStep:
        """Get a specific step with validation."""
        result = await self.db.execute(
            select(DriverStep).where(
                and_(
                    DriverStep.booking_id == booking_id,
                    DriverStep.step_id == step_id,
                )
            )
        )
        step = result.scalars().first()

        if not step:
            raise ValueError(f"Step {step_id} not found for booking {booking_id}")

        return step

    async def _get_next_step(
        self, booking_id: UUID, current_order: int
    ) -> Optional[DriverStep]:
        """Get the next step after the current one."""
        result = await self.db.execute(
            select(DriverStep)
            .where(
                and_(
                    DriverStep.booking_id == booking_id,
                    DriverStep.step_order > current_order,
                )
            )
            .order_by(DriverStep.step_order.asc())
            .limit(1)
        )
        return result.scalars().first()

    async def _fetch_payment_method_from_dispatch(
        self, booking_id: UUID, authorization: Optional[str]
    ) -> Optional[str]:
        """Fetch payment_method from booking-engagement dispatch for this booking."""
        try:
            import httpx
            from app.core.config import BOOKING_ENGAGEMENT_BASE_URL

            headers = {"Authorization": authorization} if authorization else {}
            async with httpx.AsyncClient(timeout=5.0) as client:
                url = f"{BOOKING_ENGAGEMENT_BASE_URL}/dispatches/booking/{booking_id}"
                resp = await client.get(url, headers=headers)
                if resp.status_code != 200:
                    return None
                data = resp.json()
                if "data" in data:
                    data = data["data"]
                dispatches = data.get("dispatches", [])
                if not dispatches:
                    return None
                booking = dispatches[0].get("booking", {})
                return booking.get("payment_method")
        except Exception as e:
            logger.warning(
                f"Failed to fetch payment_method for booking {booking_id}: {e}"
            )
            return None

    async def _send_driver_arrived_sms(self, booking_id: UUID) -> None:
        """Send SMS notification when driver arrives at customer location."""
        try:
            from app.services.sms_gateway import get_sms_gateway, MessageType
            import httpx
            from app.core.config import settings

            # Get booking details from booking-engagement service
            async with httpx.AsyncClient(timeout=10.0) as client:
                booking_response = await client.get(
                    f"{settings.BOOKING_ENGAGEMENT_BASE_URL}/bookings/{booking_id}"
                )
                if booking_response.status_code != 200:
                    logger.warning(f"Failed to fetch booking {booking_id} for SMS")
                    return

                booking_data = booking_response.json()
                if "data" in booking_data:
                    booking_data = booking_data["data"]

                user_id = booking_data.get("user_id")
                reference_id = booking_data.get("reference_id", "N/A")

                # Get customer phone from customers-partners service
                customer_response = await client.get(
                    f"{settings.CUSTOMER_MANAGMENT_BASE_URL}/users/{user_id}"
                )
                if customer_response.status_code != 200:
                    logger.warning(f"Failed to fetch customer {user_id} for SMS")
                    return

                customer_data = customer_response.json()
                if "data" in customer_data:
                    customer_data = customer_data["data"]

                customer_phone = customer_data.get("phone")
                if not customer_phone:
                    logger.warning(f"No phone found for customer {user_id}")
                    return

                # Send SMS
                gateway = get_sms_gateway()
                await gateway.send_message(
                    phone=customer_phone,
                    message=f"Your technician has arrived. Please be ready. Ref: {reference_id}",
                    message_type=MessageType.WHATSAPP,
                )
                logger.info(f"Sent driver arrived SMS for booking {booking_id}")

        except Exception as e:
            logger.error(f"Failed to send driver arrived SMS: {e}", exc_info=True)

    async def _check_car_ready_for_pickup(self, booking_id: UUID) -> Optional[bool]:
        """
        Check if car is ready for pickup for valet bookings.

        Returns:
            True if car is ready (or not a valet booking) - allows auto-start
            False if valet booking but car not ready yet - prevents auto-start
            None if error checking - prevents auto-start (conservative approach)
        """
        try:
            import httpx
            from app.core.config import settings

            async with httpx.AsyncClient(timeout=5.0) as client:
                booking_response = await client.get(
                    f"{settings.BOOKING_ENGAGEMENT_BASE_URL}/bookings/{booking_id}"
                )
                if booking_response.status_code != 200:
                    logger.warning(
                        f"Failed to fetch booking {booking_id} for car ready check"
                    )
                    return None  # Error checking - prevent auto-start (conservative)

                booking_data = booking_response.json()
                if "data" in booking_data:
                    booking_data = booking_data["data"]

                # Check if this is a valet booking
                routing_option = booking_data.get("routing_option")
                if routing_option != "hakim_valet":
                    # Not a valet booking - allow auto-start
                    return True

                # For valet bookings, check sc_workflow_state
                sc_workflow_state = booking_data.get("sc_workflow_state", {})
                car_ready_step = sc_workflow_state.get("car_ready_for_pickup", {})
                car_ready_status = car_ready_step.get("status", "pending")

                if car_ready_status == "completed":
                    # Car is ready - allow auto-start
                    return True
                else:
                    # Car not ready yet - don't auto-start
                    return False

        except Exception as e:
            logger.error(
                f"Failed to check car ready for pickup for booking {booking_id}: {e}",
                exc_info=True,
            )
            return None  # Error checking - prevent auto-start (conservative)

    async def _handle_valet_delivery_to_sc(
        self, booking_id: UUID, authorization: Optional[str] = None
    ) -> None:
        """
        Handle valet delivery to service center step completion.

        Calls booking-engagement's dedicated valet delivery endpoint, which
        emits valet.delivered_to_sc so the service center is notified.
        No new booking status is introduced.
        """
        try:
            import httpx
            from app.core.config import settings

            headers = {}
            if authorization:
                headers["Authorization"] = (
                    authorization
                    if authorization.startswith("Bearer ")
                    else f"Bearer {authorization}"
                )

            # Get booking details from booking-engagement service
            async with httpx.AsyncClient(timeout=10.0) as client:
                booking_response = await client.get(
                    f"{settings.BOOKING_ENGAGEMENT_BASE_URL}/bookings/{booking_id}",
                    headers=headers,
                )
                if booking_response.status_code != 200:
                    logger.warning(
                        f"Failed to fetch booking {booking_id} for valet delivery handling: {booking_response.status_code}"
                    )
                    return

                booking_data = booking_response.json()
                if "data" in booking_data:
                    booking_data = booking_data["data"]

                # Verify this is a valet booking
                routing_option = booking_data.get("routing_option")
                if routing_option != "hakim_valet":
                    logger.info(
                        f"Skipping valet delivery handling - not a valet booking (routing_option={routing_option})"
                    )
                    return

                # Call valet delivery endpoint (booking-engagement emits valet.delivered_to_sc)
                resp = await client.post(
                    f"{settings.BOOKING_ENGAGEMENT_BASE_URL}/bookings/{booking_id}/valet/delivered-to-service-center",
                    headers=headers,
                )

                if resp.status_code != 200:
                    logger.error(
                        f"Failed to mark valet delivery for booking {booking_id}: {resp.status_code} {resp.text}"
                    )
                    return

                logger.info(
                    f"Marked valet delivery to service center for booking {booking_id}"
                )

        except Exception as e:
            logger.error(f"Failed to handle valet delivery to SC: {e}", exc_info=True)

    async def _send_driver_en_route_sms(self, booking_id: UUID) -> None:
        """Send SMS notification when driver starts driving to customer."""
        try:
            from app.services.sms_gateway import get_sms_gateway, MessageType
            import httpx
            from app.core.config import settings

            # Get booking details
            async with httpx.AsyncClient(timeout=10.0) as client:
                booking_response = await client.get(
                    f"{settings.BOOKING_ENGAGEMENT_BASE_URL}/bookings/{booking_id}"
                )
                if booking_response.status_code != 200:
                    logger.warning(f"Failed to fetch booking {booking_id} for SMS")
                    return

                booking_data = booking_response.json()
                if "data" in booking_data:
                    booking_data = booking_data["data"]

                user_id = booking_data.get("user_id")
                reference_id = booking_data.get("reference_id", "N/A")

                # Get customer phone
                customer_response = await client.get(
                    f"{settings.CUSTOMER_MANAGMENT_BASE_URL}/users/{user_id}"
                )
                if customer_response.status_code != 200:
                    logger.warning(f"Failed to fetch customer {user_id} for SMS")
                    return

                customer_data = customer_response.json()
                if "data" in customer_data:
                    customer_data = customer_data["data"]

                customer_phone = customer_data.get("phone")
                if not customer_phone:
                    logger.warning(f"No phone found for customer {user_id}")
                    return

                # Send SMS
                gateway = get_sms_gateway()
                await gateway.send_message(
                    phone=customer_phone,
                    message=f"Your technician is on the way. Track arrival in real-time. Ref: {reference_id}",
                    message_type=MessageType.WHATSAPP,
                )
                logger.info(f"Sent driver en route SMS for booking {booking_id}")

        except Exception as e:
            logger.error(f"Failed to send driver en route SMS: {e}", exc_info=True)

    async def _get_dispatch_id_for_booking(self, booking_id: UUID) -> Optional[UUID]:
        """
        Get the active dispatch_id for a booking.
        Makes an HTTP request to booking-engagement service.
        """
        try:
            import httpx
            from app.core.config import settings

            # Use the booking engagement base URL from config
            base_url = getattr(
                settings,
                "BOOKING_ENGAGEMENT_BASE_URL",
                "http://localhost:8001/bookings/v1",
            )

            async with httpx.AsyncClient(timeout=5.0) as client:
                response = await client.get(
                    f"{base_url}/dispatches/booking/{booking_id}"
                )

                if response.status_code == 200:
                    dispatches = response.json()
                    # Find the active dispatch (ACCEPTED or IN_PROGRESS)
                    for dispatch in dispatches:
                        if dispatch.get("status") in ["ACCEPTED", "IN_PROGRESS"]:
                            return UUID(dispatch["dispatch_id"])

                logger.debug(f"No active dispatch found for booking {booking_id}")
                return None

        except Exception as e:
            logger.warning(f"Failed to fetch dispatch_id for booking {booking_id}: {e}")
            return None

    async def _publish_step_event(
        self,
        step: DriverStep,
        previous_status: str,
        actor_id: UUID,
        actor_role: ActorRole,
        next_step_name: Optional[str] = None,
    ) -> None:
        """Publish a driver.step_updated event."""
        logger.info(
            f"📢 Publishing step event: booking_id={step.booking_id}, step_name={step.step_name}, status={previous_status}→{step.status}"
        )

        # Fetch company_id from booking
        company_id = await self._get_booking_company_id(step.booking_id)
        logger.info(f"Company ID for step event: {company_id}")

        target_rooms = await determine_target_rooms(
            step.booking_id,
            EventType.DRIVER_STEP_UPDATED,
            include_admin=True,
            company_id=company_id,
        )
        logger.info(
            f"Target rooms for step event: {target_rooms} (company_id={company_id}, booking_id={step.booking_id})"
        )

        # Verify company room is included if company_id exists
        if company_id:
            expected_company_room = f"company:{company_id}:bookings"
            if expected_company_room not in target_rooms:
                logger.error(
                    f"❌ Company room missing from target_rooms! Expected: {expected_company_room}, "
                    f"Got: {target_rooms}, company_id={company_id}"
                )
            else:
                logger.info(
                    f"✅ Company room verified in target_rooms: {expected_company_room}"
                )

        # Fetch dispatch_id from booking service
        dispatch_id = await self._get_dispatch_id_for_booking(step.booking_id)

        await publish_event(
            event_type=EventType.DRIVER_STEP_UPDATED,
            booking_id=step.booking_id,
            actor_id=actor_id,
            actor_role=actor_role,
            data={
                "step_id": step.step_id,
                "step_name": step.step_name,
                "step_display_name": step.step_display_name,
                "step_order": step.step_order,
                "previous_status": previous_status,
                "new_status": step.status,
                "service_type": step.service_type,
                "driver_id": step.driver_id,
                "step_metadata": step.step_data,
                "next_step": next_step_name,
                "requires_approval": step.step_data.get("requires_approval", False)
                if step.step_data
                else False,
            },
            target_rooms=target_rooms,
            dispatch_id=dispatch_id,
        )
        logger.info("✅ Step event published successfully")

    async def _get_booking_company_id(self, booking_id: UUID) -> Optional[UUID]:
        """Fetch company_id from booking-engagement service."""
        try:
            import httpx
            from app.core.config import BOOKING_ENGAGEMENT_BASE_URL

            url = f"{BOOKING_ENGAGEMENT_BASE_URL}/bookings/{booking_id}/company-id"
            logger.info(f"Fetching company_id for booking {booking_id} from {url}")

            async with httpx.AsyncClient(timeout=5.0) as client:
                response = await client.get(url)
                logger.info(
                    f"Company ID fetch response: status={response.status_code}, body={response.text}"
                )

                if response.status_code == 200:
                    response_data = response.json()
                    logger.debug(f"Raw response_data: {response_data}")

                    # Handle nested response structure {"data": {"company_id": "..."}}
                    data = response_data.get("data", response_data)
                    company_id_value = data.get("company_id")
                    logger.info(
                        f"Extracted company_id_value: {company_id_value} (type: {type(company_id_value)})"
                    )

                    # Handle different response formats:
                    # 1. {"company_id": "uuid-string"} - string UUID
                    # 2. {"company_id": None} - Python None (JSON null)
                    # 3. {"company_id": "None"} - string "None" (should be treated as None)
                    if company_id_value is None:
                        logger.info(
                            f"No company_id for booking {booking_id} (non-B2B booking, got None)"
                        )
                        return None
                    elif isinstance(company_id_value, str):
                        if company_id_value.lower() in ["none", "null", ""]:
                            logger.info(
                                f"No company_id for booking {booking_id} (got string '{company_id_value}')"
                            )
                            return None
                        else:
                            # Valid UUID string
                            try:
                                company_id = UUID(company_id_value)
                                logger.info(
                                    f"✅ Found company_id for booking {booking_id}: {company_id}"
                                )
                                return company_id
                            except (ValueError, TypeError) as e:
                                logger.warning(
                                    f"Invalid company_id format: {company_id_value}, error: {e}"
                                )
                                return None
                    else:
                        logger.warning(
                            f"Unexpected company_id type: {type(company_id_value)}, value: {company_id_value}"
                        )
                        return None
                else:
                    logger.warning(
                        f"Failed to fetch company_id: HTTP {response.status_code}"
                    )
                    return None
        except Exception as e:
            logger.error(
                f"❌ Failed to fetch company_id for booking {booking_id}: {e}",
                exc_info=True,
            )
            return None


# Global service factory
def get_step_service(db: AsyncSession) -> StepService:
    """Get a step service instance."""
    return StepService(db)
