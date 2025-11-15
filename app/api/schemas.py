from datetime import datetime, timezone
from pydantic import BaseModel, Field
from typing import Optional


class HealthCheck(BaseModel):
    status: str = Field(default="OK", description="Health status")
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp of the health check",
    )
    version: str = Field(default="v1", description="Version of the API")


class UserCreate(BaseModel):
    name: str
    email: str
    age: Optional[int] = None


class UserResponse(BaseModel):
    id: int
    name: str
    email: str
    age: Optional[int] = None
