"""
Service for fetching fee details for driver payment collection.
Handles both show_price (fixed) and contact_call_centre (quote-based) scenarios.
When customer rejected inspection (contact_call_centre), returns only inspection + transport fees.
"""

import logging
import math
from typing import Optional, Dict
from uuid import UUID

import httpx
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.config import BOOKING_ENGAGEMENT_BASE_URL, CUSTOMER_MANAGMENT_BASE_URL

logger = logging.getLogger(__name__)

# Fee item names that are charged when inspection is rejected (only inspection + transport)
INSPECTION_REJECTED_FEE_NAMES = frozenset(
    {"Inspection Fee", "Transportation Fee", "Transportation"}
)


def _round_up_to_nearest_50(amount: float) -> float:
    """Round up to the next multiple of 50 (matches booking-engagement round_to_nearest_50)."""
    if amount <= 0:
        return 0.0
    return math.ceil(amount / 50.0) * 50.0


def _round_whole_iqd(amount: float) -> float:
    """Round to whole IQD so fee-details total matches what we charge (FIB/FastPay)."""
    return round(amount, 0)


class FeeDetailsService:
    """Service for fetching unified fee details for bookings."""

    def __init__(self, db: Optional[AsyncSession] = None):
        self.booking_base_url = BOOKING_ENGAGEMENT_BASE_URL
        self.db = db

    async def get_fee_details(self, booking_id: UUID, authorization: str) -> Dict:
        """
        Get fee details for a booking.

        Handles both scenarios:
        1. show_price: Returns fixed price from booking
        2. contact_call_centre: Returns quote details from quotation

        Args:
            booking_id: The booking ID
            authorization: Authorization header (Bearer token)

        Returns:
            Dictionary with fee breakdown, subtotal, and total
        """
        try:
            # Fetch booking details
            async with httpx.AsyncClient(timeout=10.0) as client:
                booking_response = await client.get(
                    f"{self.booking_base_url}/bookings/{booking_id}",
                    headers={"Authorization": authorization},
                )

                if booking_response.status_code != 200:
                    logger.error(
                        f"Failed to fetch booking {booking_id}: "
                        f"{booking_response.status_code} - {booking_response.text}"
                    )
                    raise ValueError(
                        f"Failed to fetch booking: {booking_response.text}"
                    )

                booking_data = booking_response.json()
                if "data" in booking_data:
                    booking_data = booking_data["data"]

                # Check if booking has quotation_id
                quotation_id = None
                if booking_data.get("quote") and booking_data["quote"].get(
                    "quotation_id"
                ):
                    quotation_id = booking_data["quote"]["quotation_id"]

                payment_method: str = (booking_data.get("payment_method") or "").lower()

                # Determine if cash collection is required
                requires_cash_collection = payment_method in [
                    "cod",
                    "cash",
                    "pay_on_delivery",
                ]

                # Get fee details regardless of payment method
                if quotation_id:
                    fee_details = await self._get_fee_details_from_quotation(
                        quotation_id, authorization
                    )
                    # When customer rejected inspection, overall_status is "Rejected" (or "Cancelled");
                    # they only pay inspection fee + transportation fee
                    # GET booking returns overall_status (not status)
                    raw_status = booking_data.get("status") or booking_data.get(
                        "overall_status"
                    )
                    booking_status = (raw_status or "").strip().lower()
                    logger.info(
                        f"[fee-details] booking_id={booking_id} quotation_id={quotation_id} "
                        f"raw_status={raw_status!r} normalized={booking_status!r}"
                    )
                    if booking_status in ("cancelled", "rejected"):
                        fee_details = self._filter_fee_to_inspection_and_transport(
                            fee_details
                        )
                else:
                    # Use fixed price from booking
                    fee_details = await self._get_fee_details_from_booking(
                        booking_data, authorization
                    )

                # Add payment method info to response
                fee_details["requires_cash_collection"] = requires_cash_collection
                fee_details["payment_method"] = (
                    payment_method if payment_method else None
                )

                return fee_details

        except httpx.HTTPError as e:
            logger.error(f"HTTP error fetching fee details: {e}", exc_info=True)
            raise ValueError(f"Failed to communicate with booking service: {str(e)}")
        except Exception as e:
            logger.error(f"Error fetching fee details: {e}", exc_info=True)
            raise

    def _filter_fee_to_inspection_and_transport(self, fee_details: Dict) -> Dict:
        """
        When booking is cancelled or rejected (customer rejected inspection), return only
        inspection fee + transportation fee. Mutates and returns fee_details.
        """
        breakdown = fee_details.get("fee_breakdown", [])
        allowed = [
            item
            for item in breakdown
            if item.get("name", "").strip() in INSPECTION_REJECTED_FEE_NAMES
        ]
        if not allowed:
            allowed = [
                item
                for item in breakdown
                if "inspection" in (item.get("name") or "").lower()
                or "transport" in (item.get("name") or "").lower()
            ]
        if not allowed:
            logger.warning(
                "Booking cancelled/rejected (inspection rejected) but no inspection/transport fee in breakdown"
            )
            return fee_details

        def _item_total(item: Dict) -> float:
            total = float(item.get("price", 0))
            for addon in item.get("addons") or []:
                total += float(addon.get("price", 0))
            return total

        subtotal = sum(_item_total(item) for item in allowed)
        fee_details["fee_breakdown"] = allowed
        fee_details["subtotal"] = _round_whole_iqd(subtotal)
        fee_details["total"] = _round_whole_iqd(subtotal)
        logger.info(
            f"Booking cancelled/rejected (inspection rejected): fee-details restricted to inspection + transport only (subtotal={subtotal})"
        )
        return fee_details

    async def _get_fee_details_from_quotation(
        self, quotation_id: UUID, authorization: str
    ) -> Dict:
        """
        Get fee details from quotation.

        Args:
            quotation_id: The quotation ID
            authorization: Authorization header

        Returns:
            Dictionary with fee breakdown from quotation
        """
        try:
            # The quotations endpoint is at /bookings/v1/quotations/{quotation_id}
            # booking_base_url already includes /bookings/v1
            async with httpx.AsyncClient(timeout=10.0) as client:
                # The quotations router is mounted at /quotations under /bookings/v1
                quote_response = await client.get(
                    f"{self.booking_base_url.replace('/bookings/v1', '')}/bookings/v1/quotations/{quotation_id}",
                    headers={"Authorization": authorization},
                )

                if quote_response.status_code != 200:
                    logger.error(
                        f"Failed to fetch quotation {quotation_id}: "
                        f"{quote_response.status_code} - {quote_response.text}"
                    )
                    raise ValueError(
                        f"Failed to fetch quotation: {quote_response.text}"
                    )

                quote_data = quote_response.json()
                if "data" in quote_data:
                    quote_data = quote_data["data"]

                # Build fee breakdown from quotation services and parts
                fee_items = []

                # Add services with nested addons
                for service in quote_data.get("services", []):
                    service_catalogue_id = service.get("service_catalogue_id")
                    # Default service name (fallback if fetch fails)
                    service_name = (
                        f"Service {service_catalogue_id}"
                        if service_catalogue_id
                        else "Service"
                    )

                    # Fetch service name and addon names from service catalog
                    addon_names_by_id: dict[str, str] = {}
                    if service_catalogue_id:
                        try:
                            async with httpx.AsyncClient(timeout=5.0) as catalog_client:
                                catalog_response = await catalog_client.get(
                                    f"{CUSTOMER_MANAGMENT_BASE_URL}/service-catalog/by-id/{service_catalogue_id}",
                                    headers={"Authorization": authorization},
                                )
                                if catalog_response.status_code == 200:
                                    catalog_result = catalog_response.json()
                                    # Extract data field (may be list or dict)
                                    catalog_data = catalog_result.get("data")
                                    if (
                                        isinstance(catalog_data, list)
                                        and len(catalog_data) > 0
                                    ):
                                        catalog_data = catalog_data[0]
                                    if isinstance(catalog_data, dict):
                                        catalog_name = catalog_data.get("name")
                                        if catalog_name:
                                            service_name = catalog_name
                                # Fetch addons for this service to resolve addon names
                                addons_response = await catalog_client.get(
                                    f"{CUSTOMER_MANAGMENT_BASE_URL}/service-catalog/{service_catalogue_id}/addons",
                                    headers={"Authorization": authorization},
                                )
                                if addons_response.status_code == 200:
                                    addons_list_resp = addons_response.json()
                                    addons_raw = (
                                        addons_list_resp.get("data", [])
                                        if isinstance(addons_list_resp, dict)
                                        else addons_list_resp
                                    )
                                    if isinstance(addons_raw, list):
                                        for a in addons_raw:
                                            aid = a.get("service_addon_id") or a.get(
                                                "id"
                                            )
                                            aname = a.get("name")
                                            if aid is not None and aname:
                                                addon_names_by_id[str(aid).lower()] = (
                                                    aname
                                                )
                                        if addons_raw and not addon_names_by_id:
                                            logger.warning(
                                                "Addons list returned but no names extracted for %s; keys per item: %s",
                                                service_catalogue_id,
                                                [
                                                    list(a.keys())
                                                    for a in addons_raw[:2]
                                                ],
                                            )
                                else:
                                    logger.warning(
                                        "Addons fetch for service_catalogue_id=%s returned status=%s",
                                        service_catalogue_id,
                                        addons_response.status_code,
                                    )
                        except Exception as e:
                            logger.warning(
                                "Failed to fetch service catalog / addons for %s: %s",
                                service_catalogue_id,
                                e,
                                exc_info=True,
                            )
                            # Keep default service_name with UUID

                    service_total = service.get("total_amount")
                    if service_total is not None:
                        # Collect addons for this service (API returns "addons" via serialization_alias)
                        service_addons = []
                        addons_list = (
                            service.get("addons")
                            or service.get("quotation_addons")
                            or []
                        )
                        for addon in addons_list:
                            addon_total = addon.get("total_amount")
                            if addon_total is not None:
                                addon_id = addon.get("service_addon_id")
                                addon_name = (
                                    addon_names_by_id.get(str(addon_id).lower())
                                    if addon_id is not None
                                    else None
                                ) or f"Addon {addon_id or 'N/A'}"
                                service_addons.append(
                                    {
                                        "name": addon_name,
                                        "description": f"Quantity: {addon.get('quantity', 1)}",
                                        "price": _round_whole_iqd(float(addon_total)),
                                        "type": "addon",
                                    }
                                )

                        service_item = {
                            "name": service_name,
                            "description": f"Quantity: {service.get('quantity', 1)}",
                            "price": _round_whole_iqd(float(service_total)),
                            "type": "service",
                            "addons": service_addons
                            if service_addons
                            else [],  # Empty array for services with no addons
                        }
                        fee_items.append(service_item)

                # Add parts (parts don't have addons - separate structure)
                for part in quote_data.get("parts", []):
                    part_total = part.get("total_amount")
                    if part_total is not None:
                        fee_items.append(
                            {
                                "name": part.get("part_description", "Part"),
                                "description": f"Quantity: {part.get('quantity', 1)}",
                                "price": _round_whole_iqd(float(part_total)),
                                "type": "part",
                            }
                        )

                # Compute express surcharge and round-off for display (quotation amounts already include it)
                is_express = quote_data.get("is_express") is True
                express_surcharge_amount = None
                round_off_amount: Optional[float] = None
                if is_express:

                    def _item_total(it: Dict) -> float:
                        p = float(it.get("price", 0))
                        if it.get("addons"):
                            p += sum(float(a.get("price", 0)) for a in it["addons"])
                        return p

                    services_parts_total = sum(_item_total(it) for it in fee_items)
                    if services_parts_total > 0:
                        express_surcharge_amount = round(
                            services_parts_total - (services_parts_total / 1.25), 2
                        )
                        if express_surcharge_amount <= 0:
                            express_surcharge_amount = None
                        # Round-off: raw subtotal * 1.25 rounded up to nearest 50 IQD
                        raw_express_subtotal = services_parts_total * 1.25
                        rounded_subtotal = _round_up_to_nearest_50(raw_express_subtotal)
                        round_off_amount = round(
                            rounded_subtotal - raw_express_subtotal, 2
                        )
                    else:
                        round_off_amount = 0.0

                # Inspection fee: read from quotation (quote_data is already unwrapped from "data")
                inspection_fee_amount = quote_data.get("inspection_fee_amount")
                inspection_fee_float = 0.0
                if inspection_fee_amount is not None:
                    inspection_fee_float = _round_whole_iqd(
                        float(inspection_fee_amount)
                    )
                    if inspection_fee_float > 0:
                        fee_items.append(
                            {
                                "name": "Inspection Fee",
                                "description": "Inspection fee",
                                "price": inspection_fee_float,
                                "type": "service",
                                "addons": [],
                            }
                        )

                # Transportation fee
                transportation_fee_amount = quote_data.get("transportation_fee_amount")
                transportation_fee_float = 0.0
                if transportation_fee_amount is not None:
                    transportation_fee_float = _round_whole_iqd(
                        float(transportation_fee_amount)
                    )
                    if transportation_fee_float > 0:
                        fee_items.append(
                            {
                                "name": "Transportation Fee",
                                "description": "Transportation fee",
                                "price": transportation_fee_float,
                                "type": "service",
                                "addons": [],
                            }
                        )

                # Calculate subtotal (sum of all items including nested addons)
                def calculate_item_total(item: Dict) -> float:
                    """Calculate total for an item including its addons."""
                    total: float = float(item["price"])
                    if item.get("addons"):
                        total += sum(float(addon["price"]) for addon in item["addons"])
                    return total

                subtotal: float = sum(calculate_item_total(item) for item in fee_items)

                # Get total from quotation - handle None; round to whole IQD (matches charge)
                total_amount_val = quote_data.get("total_amount")
                total = (
                    float(total_amount_val)
                    if total_amount_val is not None
                    else subtotal
                )
                subtotal = _round_whole_iqd(subtotal)
                total = _round_whole_iqd(total)

                result = {
                    "booking_id": str(quote_data.get("booking_id")),
                    "quotation_id": str(quotation_id),
                    "price_mode": "contact_call_centre",
                    "fee_breakdown": fee_items,
                    "subtotal": subtotal,
                    "total": total,
                    "currency": quote_data.get("currency", "IQD"),
                }
                if is_express:
                    result["is_express"] = True
                if express_surcharge_amount is not None:
                    result["express_surcharge_amount"] = _round_whole_iqd(
                        express_surcharge_amount
                    )
                # Use quotation's round_off_amount when available (matches quotation API)
                quote_round_off = quote_data.get("round_off_amount")
                if quote_round_off is not None:
                    result["round_off_amount"] = _round_whole_iqd(
                        float(quote_round_off)
                    )
                elif is_express and round_off_amount is not None:
                    result["round_off_amount"] = _round_whole_iqd(round_off_amount)

                # One short line for express: use round_off_amount + amount before round so user understands total
                if is_express and services_parts_total > 0:
                    rounded_to_50_from_total = (
                        total - inspection_fee_float - transportation_fee_float
                    )
                    if quote_round_off is not None:
                        quote_round_off_float = float(quote_round_off)
                        after_express_before_round = round(
                            rounded_to_50_from_total - quote_round_off_float, 2
                        )
                        round_off_display = round(quote_round_off_float, 2)
                    else:
                        after_express_before_round = round(
                            float(services_parts_total) * 1.25, 2
                        )
                        round_off_display = round(
                            rounded_to_50_from_total - after_express_before_round, 2
                        )
                    result["total_explanation"] = (
                        f"Amount before rounding: {after_express_before_round}. "
                        f"Rounded up to next 50 IQD = {_round_whole_iqd(rounded_to_50_from_total)}. "
                        f"Round-off: {round_off_display}."
                    )
                return result

        except httpx.HTTPError as e:
            logger.error(f"HTTP error fetching quotation: {e}", exc_info=True)
            raise ValueError(f"Failed to fetch quotation: {str(e)}")

    async def _get_fee_details_from_booking(
        self, booking_data: Dict, authorization: str
    ) -> Dict:
        """
        Get fee details from booking (fixed price scenario).

        Args:
            booking_data: Booking data dictionary
            authorization: Authorization header

        Returns:
            Dictionary with fee breakdown from booking
        """
        # Build fee breakdown from booking fields
        fee_items = []

        # Add service price if available (whole IQD for display/charge consistency)
        service_price = booking_data.get("service_price")
        if service_price is not None:
            service_price_float = _round_whole_iqd(float(service_price))
            if service_price_float > 0:
                # Get service name from service_catalog nested object
                service_name = "Service"  # Default
                service_catalog = booking_data.get("service_catalog")

                if service_catalog and isinstance(service_catalog, dict):
                    # Extract name from service_catalog
                    service_name = service_catalog.get("name", "Service")
                    logger.info(
                        f"Using service name from service_catalog: {service_name}"
                    )
                else:
                    logger.warning(
                        "No service_catalog found in booking data, using default 'Service'"
                    )

                routing_option = booking_data.get("routing_option", "")

                # For towing, indicate it includes transportation
                if routing_option == "tow_partner":
                    description = "Towing service (includes transportation)"
                else:
                    description = "Base service price"

                fee_items.append(
                    {
                        "name": service_name,
                        "description": description,
                        "price": service_price_float,
                        "type": "service",
                        "addons": [],  # Empty array for services with no addons
                    }
                )

        # Add transportation cost if available and greater than 0
        # For towing services, transportation_cost is 0 (included in service_price)
        transportation_cost = booking_data.get("transportation_cost")
        routing_option = booking_data.get("routing_option", "")

        if transportation_cost is not None and routing_option not in [
            "towing",
            "tow_partner",
        ]:
            transportation_cost_float = _round_whole_iqd(float(transportation_cost))
            if transportation_cost_float > 0:
                fee_items.append(
                    {
                        "name": "Transportation",
                        "description": "Transportation cost",
                        "price": transportation_cost_float,
                        "type": "service",
                        "addons": [],  # Empty array for services with no addons
                    }
                )

        # For show_price only: add inspection fee from service category (service_center / valet).
        # contact_call_centre uses quotation and fee breakdown comes from _get_fee_details_from_quotation.
        price_mode = (
            (booking_data.get("price_mode") or "")
            .strip()
            .lower()
            .replace(" ", "_")
            .replace("-", "_")
        )
        is_show_price = price_mode in ("show_price", "showprice")
        if is_show_price and routing_option in (
            "service_centre",
            "service_center",
            "hakim_valet",
        ):
            service_catalog = booking_data.get("service_catalog")
            if isinstance(service_catalog, dict):
                category_id = service_catalog.get("category_id")
                if not category_id and isinstance(
                    service_catalog.get("category"), dict
                ):
                    category_id = service_catalog["category"].get("category_id")
                if category_id:
                    try:
                        async with httpx.AsyncClient(timeout=10.0) as client:
                            inspection_url = f"{CUSTOMER_MANAGMENT_BASE_URL}/service-config/inspection-fees/public?category_id={category_id}"
                            inspection_response = await client.get(
                                inspection_url,
                                headers={"Authorization": authorization},
                            )
                            if inspection_response.status_code == 200:
                                inspection_data = inspection_response.json()
                                fees_list = (
                                    inspection_data
                                    if isinstance(inspection_data, list)
                                    else inspection_data.get("data", [])
                                )
                                if isinstance(fees_list, list) and len(fees_list) > 0:
                                    first_fee = fees_list[0]
                                    fee_amount = _round_whole_iqd(
                                        float(
                                            first_fee.get("fee_amount", 0)
                                            if isinstance(first_fee, dict)
                                            else getattr(first_fee, "fee_amount", 0)
                                        )
                                    )
                                    if fee_amount > 0:
                                        fee_items.append(
                                            {
                                                "name": "Inspection Fee",
                                                "description": "Fee for vehicle inspection",
                                                "price": fee_amount,
                                                "type": "service",
                                                "addons": [],
                                            }
                                        )
                                        logger.info(
                                            "Added inspection fee to show_price fee breakdown",
                                            extra={
                                                "category_id": str(category_id),
                                                "fee_amount": fee_amount,
                                            },
                                        )
                    except Exception as e:
                        logger.warning(
                            "Could not fetch inspection fee for fee-details: %s",
                            e,
                            exc_info=False,
                        )

        # If no items, create a single item with total (whole IQD)
        if not fee_items:
            total_amount_val = booking_data.get("total_amount")
            total = _round_whole_iqd(
                float(total_amount_val) if total_amount_val is not None else 0.0
            )
            fee_items.append(
                {
                    "name": "Final Cost",
                    "description": "Total service cost",
                    "price": total,
                    "type": "service",
                    "addons": [],  # Empty array for services with no addons
                }
            )

        # Calculate subtotal (sum of all breakdown items); round to whole IQD
        subtotal: float = sum(float(item["price"]) for item in fee_items)
        subtotal = _round_whole_iqd(subtotal)

        # Get total from booking; ensure it is not less than subtotal when we have a breakdown
        total_amount_val = booking_data.get("total_amount")
        total = float(total_amount_val) if total_amount_val is not None else subtotal
        if fee_items and total < subtotal:
            total = subtotal
        total = _round_whole_iqd(total)

        return {
            "booking_id": str(booking_data.get("booking_id")),
            "quotation_id": None,
            "price_mode": "show_price",
            "fee_breakdown": fee_items,
            "subtotal": subtotal,
            "total": total,
            "currency": "IQD",  # Default currency
        }


def get_fee_service(db: Optional[AsyncSession] = None) -> FeeDetailsService:
    """Get fee service instance."""
    return FeeDetailsService(db=db)
