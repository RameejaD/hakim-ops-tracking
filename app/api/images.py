"""
Image upload API endpoints for inspection images.
"""

from fastapi import APIRouter, UploadFile, File, HTTPException, status, Depends
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
from uuid import UUID
from typing import List
import logging

from app.core.database import get_db
from app.core.dependencies import get_user_language
from app.core.translation_utils import raise_translated_error
from app.services.s3_service import S3Service
from app.schemas.approval import InspectionImageResponse

router = APIRouter(prefix="/images")
logger = logging.getLogger(__name__)

# Maximum file size: 10MB
MAX_FILE_SIZE = 10 * 1024 * 1024

# Allowed image MIME types
ALLOWED_MIME_TYPES = {
    "image/jpeg",
    "image/jpg",
    "image/png",
    "image/webp",
    "image/heic",
}


def validate_image_file(file: UploadFile) -> None:
    """
    Validate uploaded image file.

    Args:
        file: Uploaded file

    Raises:
        HTTPException if validation fails
    """
    # Check MIME type
    if file.content_type not in ALLOWED_MIME_TYPES:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid file type. Allowed types: {', '.join(ALLOWED_MIME_TYPES)}",
        )


@router.post(
    "/upload",
    response_model=InspectionImageResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Upload inspection image",
    description="Upload an inspection image to S3 and store metadata in database",
)
async def upload_inspection_image(
    approval_request_id: UUID,
    image_type: str,  # before_service, after_service, issue_found, etc.
    file: UploadFile = File(...),
    notes: str | None = None,
    db: AsyncSession = Depends(get_db),
    user_lang: str = Depends(get_user_language),
) -> InspectionImageResponse:
    """
    Upload an inspection image.

    Args:
        approval_request_id: Approval request UUID
        image_type: Type of image (before_service, after_service, issue_found)
        file: Image file to upload
        notes: Optional notes about the image
        db: Database session

    Returns:
        InspectionImageResponse with S3 URL and metadata
    """
    # Validate file
    validate_image_file(file)

    # Read file data
    file_data = await file.read()

    # Check file size
    if len(file_data) > MAX_FILE_SIZE:
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail=f"File too large. Maximum size: {MAX_FILE_SIZE // (1024 * 1024)}MB",
        )

    try:
        # Upload to S3
        s3_service = S3Service()
        upload_result = await s3_service.upload_image(
            file_data=file_data,
            filename=file.filename or "image.jpg",
            folder="inspection_images",
            content_type=file.content_type,
        )

        # Store metadata in database
        query = text("""
            INSERT INTO inspection_images (
                approval_request_id,
                image_type,
                s3_key,
                s3_url,
                notes
            )
            VALUES (
                :approval_request_id,
                :image_type,
                :s3_key,
                :s3_url,
                :notes
            )
            RETURNING id, approval_request_id, image_type, s3_key, s3_url, notes, uploaded_at
        """)

        result = await db.execute(
            query,
            {
                "approval_request_id": str(approval_request_id),
                "image_type": image_type,
                "s3_key": upload_result["s3_key"],
                "s3_url": upload_result["s3_url"],
                "notes": notes,
            },
        )

        await db.commit()

        row = result.fetchone()

        logger.info(
            f"Uploaded inspection image: approval_request_id={approval_request_id}, "
            f"image_type={image_type}, s3_key={upload_result['s3_key']}"
        )

        return InspectionImageResponse(
            id=row.id,
            approval_request_id=UUID(row.approval_request_id),
            image_type=row.image_type,
            s3_key=row.s3_key,
            s3_url=row.s3_url,
            notes=row.notes,
            uploaded_at=row.uploaded_at,
        )

    except Exception as e:
        await db.rollback()
        logger.error(f"Failed to upload inspection image: {e}", exc_info=True)
        await raise_translated_error(
            "OPS_E003", user_lang, status.HTTP_500_INTERNAL_SERVER_ERROR
        )
        raise  # Unreachable, but satisfies type checker


@router.get(
    "/approval/{approval_request_id}",
    response_model=List[InspectionImageResponse],
    summary="Get inspection images for approval request",
    description="Retrieve all inspection images for an approval request",
)
async def get_approval_images(
    approval_request_id: UUID,
    db: AsyncSession = Depends(get_db),
) -> List[InspectionImageResponse]:
    """
    Get all inspection images for an approval request.

    Args:
        approval_request_id: Approval request UUID
        db: Database session

    Returns:
        List of inspection images
    """
    query = text("""
        SELECT id, approval_request_id, image_type, s3_key, s3_url, notes, uploaded_at
        FROM inspection_images
        WHERE approval_request_id = :approval_request_id
        ORDER BY uploaded_at DESC
    """)

    result = await db.execute(query, {"approval_request_id": str(approval_request_id)})
    rows = result.fetchall()

    return [
        InspectionImageResponse(
            id=row.id,
            approval_request_id=UUID(row.approval_request_id),
            image_type=row.image_type,
            s3_key=row.s3_key,
            s3_url=row.s3_url,
            notes=row.notes,
            uploaded_at=row.uploaded_at,
        )
        for row in rows
    ]


@router.delete(
    "/{image_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete inspection image",
    description="Delete an inspection image from S3 and database",
)
async def delete_inspection_image(
    image_id: UUID,
    db: AsyncSession = Depends(get_db),
    user_lang: str = Depends(get_user_language),
) -> None:
    """
    Delete an inspection image.

    Args:
        image_id: Image UUID
        db: Database session
    """
    # Get image metadata
    query = text("""
        SELECT id, s3_key
        FROM inspection_images
        WHERE id = :image_id
    """)

    result = await db.execute(query, {"image_id": str(image_id)})
    row = result.fetchone()

    if not row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Image {image_id} not found",
        )

    try:
        # Delete from S3
        s3_service = S3Service()
        await s3_service.delete_image(row.s3_key)

        # Delete from database
        delete_query = text("""
            DELETE FROM inspection_images
            WHERE id = :image_id
        """)

        await db.execute(delete_query, {"image_id": str(image_id)})
        await db.commit()

        logger.info(
            f"Deleted inspection image: image_id={image_id}, s3_key={row.s3_key}"
        )

    except Exception as e:
        await db.rollback()
        logger.error(f"Failed to delete inspection image: {e}", exc_info=True)
        await raise_translated_error(
            "OPS_E003", user_lang, status.HTTP_500_INTERNAL_SERVER_ERROR
        )
