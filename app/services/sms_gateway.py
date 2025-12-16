"""
Standing Tech SMS/WhatsApp Gateway Integration

This module provides integration with Standing Tech's multi-channel messaging API
for sending OTPs, notifications, and alerts via SMS, WhatsApp, and Telegram.

API Documentation: https://bulksmsiraq.com/help-faqs/
"""

import httpx
import logging
from typing import Optional, Literal
from enum import Enum

from app.core.config import settings

logger = logging.getLogger(__name__)


class MessageType(str, Enum):
    """Message delivery channel types."""

    PLAIN = "plain"  # SMS only
    WHATSAPP = "whatsapp"  # WhatsApp with SMS fallback
    TELEGRAM = "telegram"  # Telegram with SMS fallback


class MessageLanguage(str, Enum):
    """Supported message languages."""

    ENGLISH = "en"
    ARABIC = "ar"
    KURDISH = "ku"


class StandingTechGateway:
    """
    Standing Tech SMS/WhatsApp/Telegram gateway client.

    Supports multi-channel message delivery with automatic fallback:
    - WhatsApp → SMS fallback if WhatsApp fails
    - Telegram → SMS fallback if Telegram fails
    - Plain SMS for direct SMS delivery
    """

    def __init__(self):
        """Initialize Standing Tech gateway client."""
        self.base_url = getattr(
            settings,
            "STANDING_TECH_BASE_URL",
            "https://gateway.standingtech.com/api/v4",
        )
        self.api_key = getattr(settings, "STANDING_TECH_API_KEY", "")
        self.sender_id = getattr(settings, "STANDING_TECH_SENDER_ID", "HAKIM")
        self.enabled = bool(self.api_key)

        if not self.enabled:
            logger.warning(
                "Standing Tech SMS gateway not configured - SMS sending disabled"
            )
        else:
            logger.info(
                f"Standing Tech SMS gateway initialized with sender ID: {self.sender_id}"
            )

    async def send_message(
        self,
        phone: str,
        message: str,
        message_type: MessageType = MessageType.WHATSAPP,
        language: MessageLanguage = MessageLanguage.ENGLISH,
    ) -> dict:
        """
        Send a message via Standing Tech gateway.

        Args:
            phone: Recipient phone number (e.g., "9647501234567")
            message: Message content to send
            message_type: Delivery channel (plain, whatsapp, telegram)
            language: Message language (en, ar, ku)

        Returns:
            dict: API response containing status and details

        Example response:
            {
                "status": "success",
                "message_id": "msg_123456",
                "balance": 1234.56
            }
        """
        if not self.enabled:
            logger.warning(
                f"SMS gateway disabled - would have sent to {phone}: {message}"
            )
            return {
                "status": "disabled",
                "message": "SMS gateway not configured",
                "phone": phone,
            }

        # Ensure phone number starts with country code
        if not phone.startswith("964"):
            if phone.startswith("0"):
                phone = "964" + phone[1:]  # Replace leading 0 with 964
            elif phone.startswith("+964"):
                phone = phone[1:]  # Remove + sign
            else:
                phone = "964" + phone  # Add country code

        endpoint = f"{self.base_url}/sms/send"

        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

        payload = {
            "recipient": phone,
            "sender_id": self.sender_id,
            "type": message_type.value,
            "message": message,
            "lang": language.value,
        }

        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                response = await client.post(
                    endpoint,
                    json=payload,
                    headers=headers,
                )

                response_data = response.json()

                if response.status_code == 200:
                    logger.info(
                        f"Message sent successfully via {message_type.value}: "
                        f"phone={phone}, message_id={response_data.get('message_id')}"
                    )
                    return {
                        "status": "success",
                        **response_data,
                    }
                else:
                    logger.error(
                        f"Standing Tech API error: "
                        f"status={response.status_code}, response={response_data}"
                    )
                    return {
                        "status": "failed",
                        "error": response_data.get("message", "Unknown error"),
                        "code": response_data.get("code"),
                    }

        except httpx.TimeoutException:
            logger.error(f"Timeout sending message to {phone}")
            return {
                "status": "failed",
                "error": "Request timeout",
            }
        except Exception as e:
            logger.error(f"Error sending message to {phone}: {str(e)}", exc_info=True)
            return {
                "status": "failed",
                "error": str(e),
            }

    async def send_otp(
        self,
        phone: str,
        otp: str,
        message_type: MessageType = MessageType.WHATSAPP,
        language: MessageLanguage = MessageLanguage.ENGLISH,
    ) -> dict:
        """
        Send an OTP code via SMS/WhatsApp/Telegram.

        Args:
            phone: Recipient phone number
            otp: The OTP code to send
            message_type: Delivery channel
            language: Message language

        Returns:
            dict: API response
        """
        # Build OTP message based on language
        if language == MessageLanguage.ARABIC:
            message = f"رمز التحقق الخاص بك لحاكم هو: {otp}\nصالح لمدة 5 دقائق."
        elif language == MessageLanguage.KURDISH:
            message = f"کۆدی پشتڕاستکردنەوەی حاکم: {otp}\nماوەی کارایی: 5 خولەک"
        else:  # English
            message = f"Your Hakim verification code is: {otp}\nValid for 5 minutes."

        return await self.send_message(
            phone=phone,
            message=message,
            message_type=message_type,
            language=language,
        )

    async def send_booking_notification(
        self,
        phone: str,
        booking_reference: str,
        notification_type: Literal[
            "created", "confirmed", "in_progress", "completed", "cancelled"
        ],
        message_type: MessageType = MessageType.WHATSAPP,
        language: MessageLanguage = MessageLanguage.ENGLISH,
        **kwargs,
    ) -> dict:
        """
        Send booking status notification.

        Args:
            phone: Customer phone number
            booking_reference: Booking reference ID
            notification_type: Type of notification
            message_type: Delivery channel
            language: Message language
            **kwargs: Additional data (technician_name, scheduled_time, etc.)

        Returns:
            dict: API response
        """
        # Build message based on notification type and language
        messages = {
            "en": {
                "created": f"Booking {booking_reference} created successfully! We'll notify you once confirmed.",
                "confirmed": f"Booking {booking_reference} confirmed! Technician will arrive at {kwargs.get('scheduled_time', 'scheduled time')}.",
                "in_progress": f"Technician {kwargs.get('technician_name', '')} has started working on booking {booking_reference}.",
                "completed": f"Booking {booking_reference} completed! Thank you for using Hakim.",
                "cancelled": f"Booking {booking_reference} has been cancelled.",
            },
            "ar": {
                "created": f"تم إنشاء الحجز {booking_reference} بنجاح! سنخطرك بمجرد التأكيد.",
                "confirmed": f"تم تأكيد الحجز {booking_reference}! سيصل الفني في {kwargs.get('scheduled_time', 'الوقت المحدد')}.",
                "in_progress": f"الفني {kwargs.get('technician_name', '')} بدأ العمل على الحجز {booking_reference}.",
                "completed": f"اكتمل الحجز {booking_reference}! شكرًا لاستخدام حاكم.",
                "cancelled": f"تم إلغاء الحجز {booking_reference}.",
            },
        }

        lang_code = language.value
        if lang_code not in messages:
            lang_code = "en"

        message = messages[lang_code].get(
            notification_type,
            f"Booking {booking_reference} status update: {notification_type}",
        )

        return await self.send_message(
            phone=phone,
            message=message,
            message_type=message_type,
            language=language,
        )

    async def send_payment_notification(
        self,
        phone: str,
        amount: str,
        booking_reference: str,
        status: Literal["success", "failed"],
        message_type: MessageType = MessageType.WHATSAPP,
        language: MessageLanguage = MessageLanguage.ENGLISH,
    ) -> dict:
        """
        Send payment status notification.

        Args:
            phone: Customer phone number
            amount: Payment amount
            booking_reference: Booking reference ID
            status: Payment status (success/failed)
            message_type: Delivery channel
            language: Message language

        Returns:
            dict: API response
        """
        messages = {
            "en": {
                "success": f"Payment of {amount} IQD received for booking {booking_reference}. Thank you!",
                "failed": f"Payment for booking {booking_reference} failed. Please try again.",
            },
            "ar": {
                "success": f"تم استلام الدفع بمبلغ {amount} دينار عراقي للحجز {booking_reference}. شكراً لك!",
                "failed": f"فشل الدفع للحجز {booking_reference}. يرجى المحاولة مرة أخرى.",
            },
        }

        lang_code = language.value if language.value in messages else "en"
        message = messages[lang_code][status]

        return await self.send_message(
            phone=phone,
            message=message,
            message_type=message_type,
            language=language,
        )


# Global gateway instance
_gateway_instance: Optional[StandingTechGateway] = None


def get_sms_gateway() -> StandingTechGateway:
    """Get or create the global SMS gateway instance."""
    global _gateway_instance
    if _gateway_instance is None:
        _gateway_instance = StandingTechGateway()
    return _gateway_instance
