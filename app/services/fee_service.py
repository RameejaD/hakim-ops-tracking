"""
Service for fetching fee details for driver payment collection.
Handles both show_price (fixed) and contact_call_centre (quote-based) scenarios.
"""

import logging
from typing import Optional, Dict
from uuid import UUID

import httpx
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.config import BOOKING_ENGAGEMENT_BASE_URL

logger = logging.getLogger(__name__)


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
            Dictionary with fee breakdown, subtotal, VAT, and total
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

                payment_method: str = booking_data.get("payment_method", "").lower()

                # If payment is not cash/COD, return empty or error
                if payment_method not in ["cod", "cash", "pay_on_delivery"]:
                    raise ValueError(
                        f"Payment method '{payment_method}' does not require cash collection"
                    )

                # If quotation_id exists, fetch quote details
                if quotation_id:
                    return await self._get_fee_details_from_quotation(
                        quotation_id, authorization
                    )
                else:
                    # Use fixed price from booking
                    return await self._get_fee_details_from_booking(booking_data)

        except httpx.HTTPError as e:
            logger.error(f"HTTP error fetching fee details: {e}", exc_info=True)
            raise ValueError(f"Failed to communicate with booking service: {str(e)}")
        except Exception as e:
            logger.error(f"Error fetching fee details: {e}", exc_info=True)
            raise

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
                    service_name = (
                        f"Service {service.get('service_catalogue_id', 'N/A')}"
                    )
                    # Try to get service name from catalog if available
                    # For now, use a generic name
                    service_total = service.get("total_amount")
                    if service_total is not None:
                        # Collect addons for this service
                        service_addons = []
                        for addon in service.get("quotation_addons", []):
                            addon_total = addon.get("total_amount")
                            if addon_total is not None:
                                service_addons.append(
                                    {
                                        "name": f"Addon {addon.get('service_addon_id', 'N/A')}",
                                        "description": f"Quantity: {addon.get('quantity', 1)}",
                                        "price": float(addon_total),
                                        "type": "addon",
                                    }
                                )

                        service_item = {
                            "name": service_name,
                            "description": f"Quantity: {service.get('quantity', 1)}",
                            "price": float(service_total),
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
                                "price": float(part_total),
                                "type": "part",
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

                # Get total from quotation (includes VAT if applicable) - handle None
                total_amount_val = quote_data.get("total_amount")
                total = float(total_amount_val) if total_amount_val is not None else 0.0

                # Calculate VAT (difference between total and subtotal)
                vat_amount = total - subtotal

                # If VAT amount is 0 or negative, fetch VAT from config and recalculate
                if vat_amount <= 0 and subtotal > 0:
                    # Get VAT percentage from config table
                    vat_percentage = await self._get_vat_from_config()
                    if vat_percentage is None or vat_percentage == 0:
                        # Fallback: calculate from difference if total > subtotal
                        if total > subtotal:
                            vat_amount = total - subtotal
                            vat_percentage = (vat_amount / subtotal) * 100
                        else:
                            vat_percentage = 0.0
                            vat_amount = 0.0
                    else:
                        # Calculate VAT amount from percentage
                        vat_amount = (subtotal * vat_percentage) / 100
                        total = subtotal + vat_amount
                else:
                    # VAT is already included in total, calculate percentage
                    vat_percentage = 0.0
                    if subtotal > 0:
                        vat_percentage = (vat_amount / subtotal) * 100

                return {
                    "booking_id": str(quote_data.get("booking_id")),
                    "quotation_id": str(quotation_id),
                    "price_mode": "contact_call_centre",
                    "fee_breakdown": fee_items,
                    "subtotal": round(subtotal, 2),
                    "vat_percentage": round(vat_percentage, 2),
                    "vat_amount": round(vat_amount, 2),
                    "total": round(total, 2),
                    "currency": quote_data.get("currency", "IQD"),
                }

        except httpx.HTTPError as e:
            logger.error(f"HTTP error fetching quotation: {e}", exc_info=True)
            raise ValueError(f"Failed to fetch quotation: {str(e)}")

    async def _get_fee_details_from_booking(self, booking_data: Dict) -> Dict:
        """
        Get fee details from booking (fixed price scenario).

        Args:
            booking_data: Booking data dictionary

        Returns:
            Dictionary with fee breakdown from booking
        """
        # Build fee breakdown from booking fields
        fee_items = []

        # Add service price if available
        service_price = booking_data.get("service_price")
        if service_price is not None:
            service_price_float = float(service_price)
            if service_price_float > 0:
                # Get actual service name from booking data
                service_name = booking_data.get("service_name", "Service")
                routing_option = booking_data.get("routing_option", "")

                # For towing, indicate it includes transportation
                if routing_option == "towing":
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

        if transportation_cost is not None and routing_option != "towing":
            transportation_cost_float = float(transportation_cost)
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

        # If no items, create a single item with total
        if not fee_items:
            total_amount_val = booking_data.get("total_amount")
            total = float(total_amount_val) if total_amount_val is not None else 0.0
            fee_items.append(
                {
                    "name": "Final Cost",
                    "description": "Total service cost",
                    "price": total,
                    "type": "service",
                    "addons": [],  # Empty array for services with no addons
                }
            )

        # Calculate subtotal
        subtotal: float = sum(float(item["price"]) for item in fee_items)

        # Get VAT details - handle None values
        vat_percentage_val = booking_data.get("vat_percentage")
        vat_percentage = (
            float(vat_percentage_val) if vat_percentage_val is not None else None
        )

        vat_amount_val = booking_data.get("vat_amount")
        vat_amount = float(vat_amount_val) if vat_amount_val is not None else 0.0

        # Get total - handle None values
        total_amount_val = booking_data.get("total_amount")
        total = float(total_amount_val) if total_amount_val is not None else 0.0

        # Calculate VAT percentage if missing but vat_amount exists
        if vat_percentage is None:
            if vat_amount > 0 and subtotal > 0:
                # Calculate VAT percentage from vat_amount and subtotal
                vat_percentage = (vat_amount / subtotal) * 100
            else:
                # Try to get VAT from config table if database is available
                vat_percentage = await self._get_vat_from_config()
                if vat_percentage is None:
                    vat_percentage = 0.0

        # If total doesn't match subtotal + VAT, adjust
        if abs(total - (subtotal + vat_amount)) > 0.01:
            # Recalculate VAT from total
            vat_amount = total - subtotal
            if subtotal > 0:
                vat_percentage = (vat_amount / subtotal) * 100

        return {
            "booking_id": str(booking_data.get("booking_id")),
            "quotation_id": None,
            "price_mode": "show_price",
            "fee_breakdown": fee_items,
            "subtotal": round(subtotal, 2),
            "vat_percentage": round(vat_percentage, 2),
            "vat_amount": round(vat_amount, 2),
            "total": round(total, 2),
            "currency": "IQD",  # Default currency
        }

    async def _get_vat_from_config(self) -> Optional[float]:
        """
        Get VAT percentage from vat_config table if database is available.

        Returns:
            VAT percentage as float, or None if not available
        """
        if not self.db:
            return None

        try:
            # Try to query vat_config table
            # Note: This assumes ops-tracking has access to the same database
            # If not, this will fail gracefully
            from sqlalchemy import text

            result = await self.db.execute(
                text("""
                    SELECT vat_percentage
                    FROM vat_config
                    WHERE is_active = true
                    ORDER BY is_default DESC, effective_from DESC
                    LIMIT 1
                """)
            )
            row = result.first()
            if row:
                return float(row[0])
        except Exception as e:
            # If table doesn't exist or database is different, log and return None
            logger.debug(f"Could not fetch VAT from config table: {e}")
            return None

        return None


def get_fee_service(db: Optional[AsyncSession] = None) -> FeeDetailsService:
    """Get fee service instance."""
    return FeeDetailsService(db=db)
