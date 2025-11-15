from fastapi import APIRouter
from app.core.logging import get_logger
from app.api.health import router as health_router
from app.api.example import router as example_router
from app.api.test import router as test_router

logger = get_logger(__name__)

router = APIRouter()

router.include_router(health_router, tags=["Health"])

router.include_router(example_router, tags=["examples"])

router.include_router(test_router, tags=["Auth"])
logger.info("API routes configured")
