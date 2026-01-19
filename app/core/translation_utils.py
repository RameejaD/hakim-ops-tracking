"""
Translation utilities for easy integration across endpoints.
"""

from fastapi import HTTPException
from app.core.translation_service import TranslationService
import redis.asyncio as redis
from app.core.config import settings


async def translate_message(message_key: str, language: str = "en") -> str:
    """
    Translate a message key to the specified language.

    Args:
        message_key: Translation key (e.g., "OPS_E001")
        language: Target language ('en', 'ar', 'ku')

    Returns:
        Translated message text
    """
    redis_client = redis.Redis(
        host=settings.HOST,
        port=settings.PORT,
        db=settings.DB,
        decode_responses=True,
    )
    translation_service = TranslationService(redis_client)
    message = await translation_service.get_translation(message_key, language)
    await redis_client.aclose()
    return message


async def get_translated_error(
    message_key: str,
    language: str,
    status_code: int = 400,
) -> dict:
    """
    Get a translated error response dict.

    Args:
        message_key: Translation key
        language: Target language
        status_code: HTTP status code

    Returns:
        Error response dict with translated message
    """
    message = await translate_message(message_key, language)
    return {
        "detail": message,
        "message_key": message_key,
        "status_code": status_code,
    }


async def raise_translated_error(
    message_key: str,
    language: str,
    status_code: int = 400,
) -> None:
    """
    Raise HTTPException with translated message.

    Args:
        message_key: Translation key
        language: Target language
        status_code: HTTP status code

    Raises:
        HTTPException with translated message
    """
    message = await translate_message(message_key, language)
    raise HTTPException(
        status_code=status_code,
        detail=message,
    )
