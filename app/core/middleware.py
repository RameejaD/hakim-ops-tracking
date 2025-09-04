import time
from typing import Callable, Union
from uuid import uuid4

import structlog
from fastapi import Request, Response
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.types import ASGIApp


class LoggingMiddleware(BaseHTTPMiddleware):
    def __init__(self, app: ASGIApp, logger_name: str = "api.middleware"):
        super().__init__(app)
        self.logger = structlog.get_logger(logger_name)

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        # Generate unique request ID
        request_id = str(uuid4())

        # Add request context to all logs in this request
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(
            request_id=request_id,
            method=request.method,
            url=str(request.url),
            user_agent=request.headers.get("user-agent"),
            client_ip=self._get_client_ip(request),
        )

        # Add request ID to the request state for access in route handlers
        setattr(request.state, "request_id", request_id)

        start_time = time.time()

        # Log incoming request
        self.logger.info(
            "Request started",
            path=request.url.path,
            query_params=str(request.query_params) if request.query_params else None,
        )

        try:
            # Process the request
            response = await call_next(request)

            # Calculate request duration
            duration = time.time() - start_time

            # Log successful response
            self.logger.info(
                "Request completed",
                status_code=response.status_code,
                duration_ms=round(duration * 1000, 2),
            )

            # Add request ID to response headers for tracing
            response.headers["X-Request-ID"] = request_id

            return response

        except Exception as exc:
            # Calculate request duration for failed requests
            duration = time.time() - start_time

            # Log the exception
            self.logger.error(
                "Request failed",
                duration_ms=round(duration * 1000, 2),
                error=str(exc),
                exc_info=True,
            )

            # Re-raise the exception to let FastAPI handle it
            raise

    def _get_client_ip(self, request: Request) -> str:
        """
        Extract client IP address from request headers.
        Checks for common proxy headers first.
        """
        # Check for common proxy headers
        forwarded_for = request.headers.get("X-Forwarded-For")
        if forwarded_for:
            # X-Forwarded-For can contain multiple IPs, take the first one
            return forwarded_for.split(",")[0].strip()

        real_ip = request.headers.get("X-Real-IP")
        if real_ip:
            return real_ip

        # Fall back to direct client IP
        if request.client:
            return request.client.host

        return "unknown"


class HealthCheckFilter:
    """
    Middleware to reduce noise by filtering out health check endpoint logs.
    """

    def __init__(self, app, health_paths: Union[list, None] = None):
        self.app = app
        self.health_paths = health_paths or ["/health", "/healthz", "/ping"]

    async def __call__(self, scope, receive, send):
        # Check if this is a health check request
        if scope["type"] == "http":
            path = scope.get("path", "")
            if path in self.health_paths:
                # Skip logging for health checks
                structlog.contextvars.clear_contextvars()
                structlog.contextvars.bind_contextvars(
                    skip_logging=True, request_type="health_check"
                )

        await self.app(scope, receive, send)
