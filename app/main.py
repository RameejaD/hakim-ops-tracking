from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware

from app.core.logging import get_logger
from app.core.middleware import LoggingMiddleware, StandardResponseMiddleware
from app.api.router import router as api_router
from app.core.config import settings
from app.websocket import websocket_router, start_redis_listener, stop_redis_listener
from app.services.approval_timeout_service import get_approval_timeout_service


# Get logger for this module
logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan events.
    """
    # Startup
    logger.info("Application starting up", version="0.1.0")

    # Start Redis pub/sub listener for local development only
    if settings.EVENTS_LOCAL_MODE:
        try:
            await start_redis_listener()
            logger.info("Redis pub/sub listener started (local mode)")
        except Exception as e:
            logger.warning(f"Failed to start Redis listener: {e}")

    # Start role-based SQS consumers for guaranteed delivery (production only)
    # NOTE: Main SQS consumer (hakim-events-main) has been removed in favor of role-based consumers
    if not settings.EVENTS_LOCAL_MODE:
        try:
            from app.consumers.role_sqs_consumer import start_role_consumers

            await start_role_consumers()
            logger.info("Role-based SQS consumers started")
        except Exception as e:
            logger.warning(f"Failed to start role-based SQS consumers: {e}")

    # Start driver reconnection consumer (production only)
    if not settings.EVENTS_LOCAL_MODE:
        # Derive DLQ URL from driver queue URL
        driver_dlq_url = ""
        if settings.SQS_DRIVER_QUEUE_URL:
            parts = settings.SQS_DRIVER_QUEUE_URL.rsplit("/", 1)
            if len(parts) == 2:
                driver_dlq_url = f"{parts[0]}/{parts[1]}-dlq"

        logger.info(
            f"\n{'=' * 80}\n"
            f"🔧 DRIVER RECONNECTION CONSUMER CONFIGURATION\n"
            f"{'=' * 80}\n"
            f"Mode:                 {'LOCAL (Disabled)' if settings.EVENTS_LOCAL_MODE else 'PRODUCTION (Enabled)'}\n"
            f"Driver Queue URL:     {settings.SQS_DRIVER_QUEUE_URL or 'Not configured'}\n"
            f"Driver DLQ URL:      {driver_dlq_url or 'Not configured (auto-derived)'}\n"
            f"{'=' * 80}"
        )

        try:
            from app.consumers.driver_reconnect_consumer import (
                start_driver_reconnect_consumer,
            )

            await start_driver_reconnect_consumer()

            # Start DLQ handler if driver queue URL is configured
            if driver_dlq_url:
                from app.consumers.dlq_handler import start_dlq_handler

                await start_dlq_handler(driver_dlq_url)
                logger.info("Driver DLQ handler started")
        except Exception as e:
            logger.error(
                f"\n❌ FAILED TO START DRIVER RECONNECTION CONSUMER\n"
                f"   Error: {e}\n"
                f"   The service will continue running but driver reconnection processing is disabled.\n",
                exc_info=True,
            )

    # Start approval timeout service
    try:
        timeout_service = get_approval_timeout_service()
        await timeout_service.start()
        logger.info("Approval timeout service started")
    except Exception as e:
        logger.warning(f"Failed to start approval timeout service: {e}")

    # Start event persister workers for DB + SNS persistence
    try:
        from app.workers.event_persister import start_event_persister_workers

        await start_event_persister_workers()
    except Exception as e:
        logger.error(f"Failed to start event persister workers: {e}", exc_info=True)

    # Register WebSocket handlers
    try:
        from app.websocket.manager import get_websocket_manager
        from app.services.location_service import LocationService
        from app.core.database import AsyncSessionLocal

        ws_manager = get_websocket_manager()

        # Create a wrapper for location update handler that provides database session
        async def location_update_handler(conn_info, data: dict):
            """Wrapper to provide database session to location service."""
            # pyrefly: ignore  # bad-context-manager
            async with AsyncSessionLocal() as db:
                location_service = LocationService(db)
                await location_service.handle_websocket_location_update(conn_info, data)

        # Register the handler for 'location_update' messages
        ws_manager.register_handler("location_update", location_update_handler)

        logger.info("✅ WebSocket location_update handler registered")
    except Exception as e:
        logger.warning(f"Failed to register WebSocket handlers: {e}")

    yield

    # Shutdown
    logger.info("Application shutting down")

    # Stop event persister workers
    try:
        from app.workers.event_persister import stop_event_persister_workers

        await stop_event_persister_workers()
    except Exception as e:
        logger.warning(f"Error stopping event persister workers: {e}")

    # Stop approval timeout service
    try:
        timeout_service = get_approval_timeout_service()
        await timeout_service.stop()
    except Exception as e:
        logger.warning(f"Error stopping approval timeout service: {e}")

    # Stop driver reconnection consumer and DLQ handler
    try:
        from app.consumers.driver_reconnect_consumer import (
            stop_driver_reconnect_consumer,
        )
        from app.consumers.dlq_handler import stop_dlq_handler

        await stop_driver_reconnect_consumer()
        await stop_dlq_handler()
    except Exception as e:
        logger.warning(f"Error stopping driver reconnection consumer: {e}")

    # Stop role-based SQS consumers
    try:
        from app.consumers.role_sqs_consumer import stop_role_consumers

        await stop_role_consumers()
    except Exception as e:
        logger.warning(f"Error stopping role-based SQS consumers: {e}")

    # Stop Redis pub/sub listener (local mode only)
    if settings.EVENTS_LOCAL_MODE:
        try:
            await stop_redis_listener()
        except Exception as e:
            logger.warning(f"Error stopping Redis listener: {e}")


# OpenAPI tags for better documentation organization
openapi_tags = [
    {
        "name": "Health",
        "description": "Health check endpoints for monitoring application status",
    },
    {
        "name": "Auth",
        "description": "Authentication and authorization endpoints with JWT token validation",
    },
]

# Create FastAPI application
app = FastAPI(
    title="Hakim Ops Tracking API",
    description="Backend API for Hakim Ops Tracking in the Hakim application",
    version="0.1.0",
    lifespan=lifespan,
    openapi_tags=openapi_tags,
    docs_url="/ops-tracking/v1/docs",
    openapi_url="/ops-tracking/v1/openapi.json",
    redoc_url=None,  # Hide ReDoc, keep only Swagger UI
)
app.add_middleware(LoggingMiddleware)

# Add CORS middleware
cors_origins = (
    settings.CORS_ALLOWED_ORIGINS.split(",") if settings.CORS_ALLOWED_ORIGINS else ["*"]
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS", "PATCH"],
    allow_headers=["*"],
)

# Add middlewares
# pyrefly: ignore[bad-argument-type]
app.add_middleware(StandardResponseMiddleware)


# Include API routes with service-specific versioning
app.include_router(api_router, prefix="/ops-tracking/v1")

# Include WebSocket routes
app.include_router(websocket_router, prefix="/ops-tracking/v1", tags=["WebSocket"])


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    """
    Global exception handler that logs unhandled exceptions.
    """
    logger.error(
        "Unhandled exception occurred",
        path=request.url.path,
        method=request.method,
        error=str(exc),
        exc_info=True,
    )

    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "error": "Internal server error",
            "request_id": getattr(request.state, "request_id", None),
        },
    )


@app.get("/", include_in_schema=False)
async def root():
    """Root endpoint."""
    logger.info("Root endpoint accessed")
    return {"message": "OpenAPI documentation is available at /ops-tracking/v1/docs"}
