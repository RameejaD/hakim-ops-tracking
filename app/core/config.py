from pydantic_settings import BaseSettings, SettingsConfigDict
from pathlib import Path

env_path = Path(__file__).resolve().parent.parent.parent / ".env"


class Settings(BaseSettings):
    """Loads and validates all environment variables for the application."""

    ENVIRONMENT: str = "development"

    DATABASE_URL: str = ""

    # Service URLs (can be overridden by docker-compose)
    BOOKING_ENGAGEMENT_BASE_URL: str = ""
    CUSTOMER_MANAGMENT_BASE_URL: str = ""

    HOST: str = "localhost"
    PORT: int = 6379
    DB: int = 0

    KEYCLOAK_ISSUER: str = ""
    REALM: str = ""
    CLIENT_ID: str = ""
    OIDC_AUDIENCES: str = ""
    OIDC_ALGORITHMS: str = "RS256"
    OIDC_JWKS_CACHE_TTL_SECONDS: int = 300
    KEYCLOAK_ADMIN_USER: str = ""
    KEYCLOAK_ADMIN_PASSWORD: str = ""
    KEYCLOAK_CLIENT_SECRET: str = ""

    SECRET_KEY: str = ""

    CORS_ALLOWED_ORIGINS: str = "*"

    LOG_LEVEL: str = "INFO"

    # AWS Configuration for SNS/SQS
    AWS_REGION: str = ""
    AWS_S3_BUCKET_NAME: str = ""

    # SNS Topics
    SNS_BOOKING_EVENTS_TOPIC_ARN: str = ""
    SNS_DRIVER_EVENTS_TOPIC_ARN: str = ""
    SNS_PAYMENT_EVENTS_TOPIC_ARN: str = ""

    # SQS Queues
    SQS_WEBSOCKET_EVENTS_QUEUE_URL: str = ""
    SQS_EVENTS_DEAD_LETTER_QUEUE_URL: str = ""

    # Role-Based SQS Queues for Guaranteed Delivery
    SQS_CUSTOMER_EVENTS_QUEUE_URL: str = ""
    SQS_CUSTOMER_EVENTS_DLQ_URL: str = ""
    SQS_DRIVER_EVENTS_QUEUE_URL: str = ""
    SQS_DRIVER_EVENTS_DLQ_URL: str = ""
    SQS_ADMIN_EVENTS_QUEUE_URL: str = ""
    SQS_ADMIN_EVENTS_DLQ_URL: str = ""
    SQS_SERVICE_CENTER_EVENTS_QUEUE_URL: str = ""
    SQS_SERVICE_CENTER_EVENTS_DLQ_URL: str = ""
    SQS_COMPANY_EVENTS_QUEUE_URL: str = ""
    SQS_COMPANY_EVENTS_DLQ_URL: str = ""

    # Event system settings
    EVENTS_ENABLED: bool = True
    EVENTS_LOCAL_MODE: bool = (
        False  # Use SNS/SQS for production; set to True for local dev with Redis
    )

    # AWS SNS/SQS for Event Persistence
    AWS_SNS_TOPIC_NAME: str = "hakim-booking-events"
    AWS_SNS_REGION: str = "ap-south-1"
    AWS_SQS_QUEUE_URL: str = ""
    AWS_SQS_DLQ_URL: str = ""

    model_config = SettingsConfigDict(
        env_file=env_path,
        extra="ignore",
    )


settings = Settings()

# Service URLs based on environment
# Use environment variables if provided (from docker-compose), otherwise fall back to defaults
# Follows the same pattern as booking-engagement and admin services
if settings.BOOKING_ENGAGEMENT_BASE_URL:
    BOOKING_ENGAGEMENT_BASE_URL = settings.BOOKING_ENGAGEMENT_BASE_URL
elif settings.ENVIRONMENT == "local":
    BOOKING_ENGAGEMENT_BASE_URL = "http://127.0.0.1:8001/bookings/v1"
else:
    # Use Docker container name for internal network communication
    BOOKING_ENGAGEMENT_BASE_URL = "http://hakim_booking_engagement:8001/bookings/v1"

if settings.CUSTOMER_MANAGMENT_BASE_URL:
    CUSTOMER_MANAGMENT_BASE_URL = settings.CUSTOMER_MANAGMENT_BASE_URL
elif settings.ENVIRONMENT == "local":
    CUSTOMER_MANAGMENT_BASE_URL = "http://127.0.0.1:8000/customers/v1"
else:
    # Use Docker container name for internal network communication
    CUSTOMER_MANAGMENT_BASE_URL = "http://hakim-customers-partners:8000/customers/v1"

# Personnel service URL (same as customers-partners)
if settings.CUSTOMER_MANAGMENT_BASE_URL:
    CUSTOMERS_PARTNERS_BASE_URL = settings.CUSTOMER_MANAGMENT_BASE_URL
elif settings.ENVIRONMENT == "local":
    CUSTOMERS_PARTNERS_BASE_URL = "http://127.0.0.1:8000/customers"
else:
    # Use Docker container name for internal network communication
    CUSTOMERS_PARTNERS_BASE_URL = "http://hakim-customers-partners:8000/customers"


def get_settings() -> Settings:
    """Get settings instance."""
    return settings
