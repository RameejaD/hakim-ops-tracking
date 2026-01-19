"""
FastAPI dependencies for common functionality across endpoints.
"""

from typing import Optional
from fastapi import Request, Depends
import redis.asyncio as redis

from app.core.auth import get_current_user
from app.core.config import settings


async def get_user_language(
    request: Request,
    current_user: Optional[dict] = Depends(get_current_user),
) -> str:
    """
    Get user's preferred language from multiple sources (in priority order):
    1. JWT token claim (language_code) - fastest, no additional lookup needed
    2. Redis cache (user_language:{user_id}) - fast fallback
    3. Accept-Language header - for unauthenticated requests
    4. Default to 'en'

    Args:
        request: FastAPI request object
        current_user: Decoded JWT token data (contains user info)

    Returns:
        Language code: 'en', 'ar', or 'ku'
    """
    # 1. Try to get language from JWT token (if Keycloak mapper is working)
    if current_user:
        token_language = current_user.get("language_code")
        if token_language and token_language in ["en", "ar", "ku"]:
            return token_language

        # 2. Fallback to Redis cache lookup
        user_id = current_user.get("sub")
        if user_id:
            try:
                redis_client = redis.Redis(
                    host=settings.HOST,
                    port=settings.PORT,
                    db=settings.DB,
                    decode_responses=True,
                )
                cache_key = f"user_language:{user_id}"
                cached_language = await redis_client.get(cache_key)
                await redis_client.aclose()

                if cached_language and cached_language in ["en", "ar", "ku"]:
                    return cached_language
            except Exception:  # nosec B110
                # Redis error - continue to next fallback
                pass

    # 3. Check Accept-Language header (for unauthenticated requests or fallback)
    accept_language = request.headers.get("Accept-Language")
    if accept_language:
        # Parse: "ar,en-US;q=0.9,en;q=0.8"
        languages = [
            lang.split(";")[0].strip().split("-")[0]
            for lang in accept_language.split(",")
        ]

        for lang in languages:
            if lang in ["ar", "ku", "en"]:
                return lang

    # 4. Default to English
    return "en"
