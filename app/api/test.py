from fastapi import APIRouter, Depends
from app.core.logging import get_logger
from app.core.auth import get_current_user

# Get logger for this module
logger = get_logger(__name__)

router = APIRouter()


@router.get("/test")
async def test_authenticated_endpoint(user: dict = Depends(get_current_user)):
    """
    Test endpoint that requires JWT authentication.
    Returns user information and success message.
    """
    logger.info("Test endpoint accessed", user=user.get("preferred_username"))

    return {
        "success": True,
        "message": "Authentication successful",
        "user": {
            "username": user.get("preferred_username"),
            "email": user.get("email"),
            "roles": user.get("realm_access", {}).get("roles", []),
        },
    }
