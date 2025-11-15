from pydantic_settings import BaseSettings, SettingsConfigDict
from pathlib import Path

env_path = Path(__file__).resolve().parent.parent.parent / ".env"


class Settings(BaseSettings):
    """Loads and validates all environment variables for the application."""

    ENVIRONMENT: str = "development"

    DATABASE_URL: str = ""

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

    model_config = SettingsConfigDict(
        env_file=env_path,
        extra="ignore",
    )


settings = Settings()
