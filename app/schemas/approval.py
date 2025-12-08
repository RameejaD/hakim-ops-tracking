"""
Pydantic schemas for approval requests and inspection images.
"""

from pydantic import BaseModel, Field
from uuid import UUID
from datetime import datetime
from typing import Optional


class InspectionImageCreate(BaseModel):
    """Request to create an inspection image."""

    approval_request_id: UUID
    image_type: str = Field(
        ..., description="Type of image (before_service, after_service, issue_found)"
    )
    notes: Optional[str] = Field(None, description="Optional notes about the image")


class InspectionImageResponse(BaseModel):
    """Inspection image response."""

    id: UUID
    approval_request_id: UUID
    image_type: str
    s3_key: str
    s3_url: str
    notes: Optional[str] = None
    uploaded_at: datetime

    class Config:
        from_attributes = True
