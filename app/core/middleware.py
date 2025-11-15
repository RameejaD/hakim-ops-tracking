import time
from typing import Callable, Union
from uuid import uuid4
from datetime import datetime, timezone
import json

import structlog
from fastapi import Request, Response, HTTPException, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.types import ASGIApp


class LoggingMiddleware(BaseHTTPMiddleware):
    def __init__(self, app: ASGIApp, logger_name: str = "api.middleware") -> None:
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

    def __init__(self, app, health_paths: Union[list, None] = None) -> None:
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


class StandardResponseMiddleware(BaseHTTPMiddleware):
    """
    Middleware to wrap all responses in the standard envelope format.
    """

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        try:
            response = await call_next(request)

            # Only wrap JSON responses and skip health checks and docs
            if response.headers.get("content-type", "").startswith(
                "application/json"
            ) and request.url.path not in [
                "/health",
                "/healthz",
                "/ping",
                "/docs",
                "/openapi.json",
                "/ops-tracking/v1/docs",
                "/ops-tracking/v1/openapi.json",
            ]:
                request_id = getattr(request.state, "request_id", str(uuid4()))

                # Parse the original response
                body = b""
                async for chunk in response.body_iterator:
                    body += chunk

                try:
                    original_data = json.loads(body.decode())
                except json.JSONDecodeError:
                    original_data = {"message": body.decode()}

                # Determine if this is an error response based on status code
                is_error = response.status_code >= 400

                if is_error:
                    # Format as error response
                    message = (
                        original_data.get("detail", str(original_data))
                        if isinstance(original_data, dict)
                        else str(original_data)
                    )

                    # Only include details if it's a dict with more than just 'detail' field
                    details = None
                    if isinstance(original_data, dict) and len(original_data) > 1:
                        details = original_data
                    elif (
                        isinstance(original_data, dict)
                        and "detail" not in original_data
                    ):
                        details = original_data

                    wrapped_response = {
                        "success": False,
                        "data": None,
                        "error": {
                            "code": f"HTTP_{response.status_code}",
                            "message": message,
                            "details": details,
                        },
                        "meta": {
                            "request_id": request_id,
                            "timestamp": datetime.now(timezone.utc).isoformat(),
                        },
                    }
                else:
                    # Format as success response
                    wrapped_response = {
                        "success": True,
                        "data": original_data,
                        "error": None,
                        "meta": {
                            "request_id": request_id,
                            "timestamp": datetime.now(timezone.utc).isoformat(),
                        },
                    }
                final_headers = dict(response.headers)

                final_headers.pop("content-length", None)
                return JSONResponse(
                    content=wrapped_response,
                    status_code=response.status_code,
                    headers=final_headers,
                )

            return response

        except HTTPException as exc:
            request_id = getattr(request.state, "request_id", str(uuid4()))

            # Standard error response
            error_response = {
                "success": False,
                "data": None,
                "error": {
                    "code": f"HTTP_{exc.status_code}",
                    "message": exc.detail
                    if isinstance(exc.detail, str)
                    else str(exc.detail),
                    "details": exc.detail if isinstance(exc.detail, dict) else None,
                },
                "meta": {
                    "request_id": request_id,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                },
            }

            return JSONResponse(content=error_response, status_code=exc.status_code)

        except Exception as exc:
            request_id = getattr(request.state, "request_id", str(uuid4()))

            # Standard error response for unexpected errors
            error_response = {
                "success": False,
                "data": None,
                "error": {
                    "code": "INTERNAL_SERVER_ERROR",
                    "message": "An unexpected error occurred",
                    "details": {"error": str(exc)},
                },
                "meta": {
                    "request_id": request_id,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                },
            }

            return JSONResponse(
                content=error_response,
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )
