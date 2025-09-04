import logging
import logging.config
import os
import sys
from typing import Any, Dict, Union

import structlog
from pythonjsonlogger import jsonlogger


def setup_logging(
    log_level: str = "INFO", json_logs: bool = True, dev_mode: bool = False
) -> None:
    """
    Configure logging for the FastAPI application.

    Args:
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        json_logs: Whether to use JSON formatted logs
        dev_mode: Whether to use development-friendly formatting
    """
    # Convert log level string to logging constant
    numeric_level = getattr(logging, log_level.upper(), logging.INFO)

    # Configure standard library logging
    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=numeric_level,
    )

    # Configure structlog
    processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
    ]

    if dev_mode:
        # Development mode: colorized console output
        processors.extend(
            [structlog.dev.set_exc_info, structlog.dev.ConsoleRenderer(colors=True)]
        )
    else:
        # Production mode: JSON formatting
        processors.extend(
            [structlog.processors.format_exc_info, structlog.processors.JSONRenderer()]
        )

    structlog.configure(
        processors=processors,
        wrapper_class=structlog.make_filtering_bound_logger(numeric_level),
        logger_factory=structlog.WriteLoggerFactory(),
        cache_logger_on_first_use=True,
    )


def get_logger(name: Union[str, None] = None) -> structlog.BoundLogger:
    """
    Get a structured logger instance.

    Args:
        name: Logger name (optional)

    Returns:
        Configured structlog logger
    """
    return structlog.get_logger(name)


class UvicornFormatter(jsonlogger.JsonFormatter):
    """Custom JSON formatter for Uvicorn logs."""

    def add_fields(
        self,
        log_record: Dict[str, Any],
        record: logging.LogRecord,
        message_dict: Dict[str, Any],
    ) -> None:
        super().add_fields(log_record, record, message_dict)
        log_record["timestamp"] = self.formatTime(record, self.datefmt)
        log_record["level"] = record.levelname
        log_record["logger"] = record.name

        # Add request ID if available
        if hasattr(record, "request_id"):
            log_record["request_id"] = getattr(record, "request_id")


def configure_uvicorn_logging(json_logs: bool = True) -> Dict[str, Any]:
    """
    Configure Uvicorn logging to match our application logging format.

    Args:
        json_logs: Whether to use JSON formatted logs

    Returns:
        Uvicorn logging configuration dictionary
    """
    if json_logs:
        formatter_class = {
            "()": "api.core.logging.UvicornFormatter",
            "format": "%(asctime)s %(name)s %(levelname)s %(message)s",
        }
    else:
        formatter_class = {
            "format": "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        }

    return {
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {
            "default": formatter_class,
        },
        "handlers": {
            "default": {
                "formatter": "default",
                "class": "logging.StreamHandler",
                "stream": "ext://sys.stdout",
            },
        },
        "loggers": {
            "uvicorn": {"handlers": ["default"], "level": "INFO", "propagate": False},
            "uvicorn.error": {"level": "INFO"},
            "uvicorn.access": {
                "handlers": ["default"],
                "level": "INFO",
                "propagate": False,
            },
        },
    }


def setup_request_logging():
    """
    Setup request-specific logging context.
    This should be called in FastAPI middleware to add request context to logs.
    """
    import uuid

    request_id = str(uuid.uuid4())
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(request_id=request_id)
    return request_id


# Environment-based configuration
def get_logging_config() -> Dict[str, Any]:
    """
    Get logging configuration based on environment variables.

    Returns:
        Dictionary with logging configuration
    """
    env = os.getenv("ENVIRONMENT", "development").lower()
    log_level = os.getenv("LOG_LEVEL", "INFO").upper()

    return {
        "log_level": log_level,
        "json_logs": env == "production",
        "dev_mode": env == "development",
    }


# Initialize logging if this module is imported
def init_logging():
    """Initialize logging with environment-based configuration."""
    config = get_logging_config()
    setup_logging(**config)


# Auto-initialize when module is imported
init_logging()

# Create a default logger for this module
logger = get_logger(__name__)
