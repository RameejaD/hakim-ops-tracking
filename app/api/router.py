from fastapi import APIRouter
from app.core.logging import get_logger
from app.api.health import router as health_router
from app.api.test import router as test_router
from app.api.steps import router as steps_router
from app.api.approvals import router as approvals_router
from app.api.events import router as events_router

logger = get_logger(__name__)

router = APIRouter()

router.include_router(health_router, tags=["Health"])
router.include_router(test_router, tags=["Auth"])
router.include_router(steps_router, tags=["Driver Steps"])
router.include_router(approvals_router, tags=["Approvals"])
router.include_router(events_router, tags=["Events"])

logger.info("API routes configured")
