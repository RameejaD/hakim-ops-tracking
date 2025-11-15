from fastapi import APIRouter
from app.core.logging import get_logger

# Get logger for this module
logger = get_logger(__name__)

router = APIRouter()


@router.get("/v1/health")
async def health_check():
    """
    Health check endpoint.
    Returns the service status and basic information.
    """
    logger.debug("Health check endpoint accessed")

    return {"status": "healthy", "service": "hakim-ops-tracking", "version": "0.1.0"}
