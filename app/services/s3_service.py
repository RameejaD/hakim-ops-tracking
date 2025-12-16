"""
S3 service for image upload and management.
"""

import aioboto3
import logging
from typing import Optional
from uuid import uuid4
from datetime import datetime, timezone
import mimetypes

from app.core.config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()


class S3Service:
    """Service for managing S3 uploads."""

    def __init__(self):
        self.session = aioboto3.Session()
        self.bucket_name = settings.AWS_S3_BUCKET_NAME
        self.region = settings.AWS_REGION

    async def upload_image(
        self,
        file_data: bytes,
        filename: str,
        folder: str = "inspection_images",
        content_type: Optional[str] = None,
    ) -> dict:
        """
        Upload an image to S3.

        Args:
            file_data: Binary file data
            filename: Original filename
            folder: S3 folder/prefix
            content_type: MIME type (auto-detected if not provided)

        Returns:
            dict with s3_key and s3_url
        """
        # Generate unique filename
        file_extension = filename.split(".")[-1] if "." in filename else "jpg"
        unique_filename = f"{uuid4().hex}.{file_extension}"
        timestamp = datetime.now(timezone.utc).strftime("%Y/%m/%d")
        s3_key = f"{folder}/{timestamp}/{unique_filename}"

        # Detect content type if not provided
        if not content_type:
            content_type, _ = mimetypes.guess_type(filename)
            if not content_type:
                content_type = "image/jpeg"  # Default fallback

        try:
            async with self.session.client(
                "s3",
                region_name=self.region,
            ) as s3_client:
                # Upload to S3
                await s3_client.put_object(
                    Bucket=self.bucket_name,
                    Key=s3_key,
                    Body=file_data,
                    ContentType=content_type,
                    Metadata={
                        "original_filename": filename,
                        "uploaded_at": datetime.now(timezone.utc).isoformat(),
                    },
                )

                # Generate S3 URL
                s3_url = f"https://{self.bucket_name}.s3.{self.region}.amazonaws.com/{s3_key}"

                logger.info(f"Successfully uploaded image to S3: {s3_key}")

                return {
                    "s3_key": s3_key,
                    "s3_url": s3_url,
                    "bucket": self.bucket_name,
                    "content_type": content_type,
                }

        except Exception as e:
            logger.error(f"Failed to upload image to S3: {e}", exc_info=True)
            raise Exception(f"S3 upload failed: {str(e)}")

    async def delete_image(self, s3_key: str) -> bool:
        """
        Delete an image from S3.

        Args:
            s3_key: S3 object key

        Returns:
            True if deleted successfully
        """
        try:
            async with self.session.client(
                "s3",
                region_name=self.region,
            ) as s3_client:
                await s3_client.delete_object(
                    Bucket=self.bucket_name,
                    Key=s3_key,
                )

                logger.info(f"Successfully deleted image from S3: {s3_key}")
                return True

        except Exception as e:
            logger.error(f"Failed to delete image from S3: {e}", exc_info=True)
            return False

    async def generate_presigned_url(
        self,
        s3_key: str,
        expiration: int = 3600,
    ) -> str:
        """
        Generate a presigned URL for temporary access.

        Args:
            s3_key: S3 object key
            expiration: URL expiration time in seconds (default: 1 hour)

        Returns:
            Presigned URL string
        """
        try:
            async with self.session.client(
                "s3",
                region_name=self.region,
            ) as s3_client:
                presigned_url = await s3_client.generate_presigned_url(
                    "get_object",
                    Params={
                        "Bucket": self.bucket_name,
                        "Key": s3_key,
                    },
                    ExpiresIn=expiration,
                )

                return presigned_url

        except Exception as e:
            logger.error(f"Failed to generate presigned URL: {e}", exc_info=True)
            raise Exception(f"Presigned URL generation failed: {str(e)}")

    async def get_image_metadata(self, s3_key: str) -> Optional[dict]:
        """
        Get metadata for an S3 object.

        Args:
            s3_key: S3 object key

        Returns:
            Dictionary with metadata or None if not found
        """
        async with self.session.client(
            "s3",
            region_name=self.region,
        ) as s3_client:
            try:
                response = await s3_client.head_object(
                    Bucket=self.bucket_name,
                    Key=s3_key,
                )

                return {
                    "content_type": response.get("ContentType"),
                    "content_length": response.get("ContentLength"),
                    "last_modified": response.get("LastModified"),
                    "metadata": response.get("Metadata", {}),
                }

            except s3_client.exceptions.NoSuchKey:
                logger.warning(f"S3 object not found: {s3_key}")
                return None
            except Exception as e:
                logger.error(f"Failed to get S3 object metadata: {e}", exc_info=True)
                return None
