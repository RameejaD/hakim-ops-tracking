from datetime import datetime
from pydantic import BaseModel, Field
from typing import Optional


class HealthCheck(BaseModel):
    status: str = Field(default="OK", description="Health status")
    timestamp: datetime = Field(
        default=datetime.utcnow(), description="Timestamp of the health check"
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
