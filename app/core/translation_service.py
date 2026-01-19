"""
Translation Service for Ops Tracking API

Reads translations from shared Redis cache. Translations are preloaded
by hakim-customers-partners service and shared across all microservices.

Cache Key Format: hakim:translation:{message_key}:{language}
"""

from typing import Optional
import redis.asyncio as redis
from app.core.logging import get_logger

logger = get_logger(__name__)


class TranslationService:
    """Translation service that reads from shared Redis cache."""

    def __init__(self, redis_client: redis.Redis):
        self.redis = redis_client
        self.cache_prefix = "hakim:translation"

    async def get_translation(
        self, message_key: str, language: str = "en", fallback_to_english: bool = True
    ) -> str:
        """
        Get translation from Redis cache.

        Args:
            message_key: Translation key (e.g., "OPS_E001")
            language: Target language ('en', 'ar', 'ku')
            fallback_to_english: If translation not found, return English

        Returns:
            Translated text
        """
        # Validate language
        if language not in ["en", "ar", "ku"]:
            language = "en"

        # Try to get from cache
        cache_key = f"{self.cache_prefix}:{message_key}:{language}"
        cached = await self.redis.get(cache_key)

        if cached:
            return cached

        # Fallback to English if requested language not found
        if fallback_to_english and language != "en":
            cache_key_en = f"{self.cache_prefix}:{message_key}:en"
            cached_en = await self.redis.get(cache_key_en)
            if cached_en:
                return cached_en

        # If not in cache at all, return the message key itself
        logger.warning(f"Translation not found in cache: {message_key}:{language}")
        return message_key


# Global translation service instance
_translation_service: Optional[TranslationService] = None


def get_translation_service(redis_client: redis.Redis) -> TranslationService:
    """Get or create the global translation service instance."""
    global _translation_service
    if _translation_service is None:
        _translation_service = TranslationService(redis_client)
    return _translation_service
