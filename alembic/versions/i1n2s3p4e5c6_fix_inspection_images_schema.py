"""fix inspection_images schema for approval requests

Revision ID: i1n2s3p4e5c6
Revises: l1o2c3a4t5i6
Create Date: 2025-12-02 17:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = 'i1n2s3p4e5c6'
down_revision: Union[str, None] = 'l1o2c3a4t5i6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Drop old inspection_images table if it exists
    op.execute("""
        DROP TABLE IF EXISTS inspection_images CASCADE
    """)

    # Create new inspection_images table with correct schema
    op.create_table(
        'inspection_images',
        sa.Column('id', postgresql.UUID(as_uuid=True), primary_key=True, server_default=sa.text('gen_random_uuid()')),
        sa.Column('approval_request_id', postgresql.UUID(as_uuid=True), nullable=False, comment='Reference to approval_requests table'),
        sa.Column('image_type', sa.String(50), nullable=False, comment='Type: before_service, after_service, issue_found'),
        sa.Column('s3_key', sa.String(500), nullable=False, comment='S3 object key'),
        sa.Column('s3_url', sa.Text, nullable=False, comment='Public S3 URL'),
        sa.Column('notes', sa.Text, nullable=True, comment='Optional notes about the image'),
        sa.Column('uploaded_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.text('NOW()'), comment='Upload timestamp'),
    )

    # Create indexes
    op.create_index('idx_inspection_images_approval_id', 'inspection_images', ['approval_request_id'], if_not_exists=True)
    op.create_index('idx_inspection_images_uploaded_at', 'inspection_images', ['uploaded_at'], if_not_exists=True)


def downgrade() -> None:
    # Drop new table
    op.drop_index('idx_inspection_images_uploaded_at', table_name='inspection_images')
    op.drop_index('idx_inspection_images_approval_id', table_name='inspection_images')
    op.drop_table('inspection_images')

    # Recreate old inspection_images table
    op.create_table(
        'inspection_images',
        sa.Column('image_id', postgresql.UUID(as_uuid=True), primary_key=True, server_default=sa.text('gen_random_uuid()')),
        sa.Column('inspection_id', postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column('s3_key', sa.String(500), nullable=False),
        sa.Column('image_url', sa.Text, nullable=False),
        sa.Column('image_type', sa.String(50), nullable=False),
        sa.Column('uploaded_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.text('NOW()')),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.text('NOW()')),
    )
    op.create_index('idx_inspection_images_inspection_id', 'inspection_images', ['inspection_id'])
