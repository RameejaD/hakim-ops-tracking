from datetime import datetime, timezone
from pydantic import BaseModel, Field


class HealthCheck(BaseModel):
    status: str = Field(default="OK", description="Health status")
    timestamp: datetime = Field(
        default=datetime.now(timezone.utc), description="Timestamp of the health check"
    )
    version: str = Field(default="v1", description="Version of the API")
