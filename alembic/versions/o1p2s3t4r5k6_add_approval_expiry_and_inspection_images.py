"""add approval expiry and inspection images table

Revision ID: o1p2s3t4r5k6
Revises: a1b2c3d4e5f6
Create Date: 2025-12-02 14:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = 'o1p2s3t4r5k6'
down_revision: Union[str, None] = 'a1b2c3d4e5f6'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Add timeout_task_id field to approval_requests table (expires_at already exists)
    op.add_column('approval_requests', sa.Column(
        'timeout_task_id',
        sa.String(255),
        nullable=True,
        comment='Background task ID for timeout handling'
    ))

    # Create inspection_images table
    op.create_table(
        'inspection_images',
        sa.Column('image_id', postgresql.UUID(as_uuid=True), primary_key=True, server_default=sa.text('gen_random_uuid()')),
        sa.Column('inspection_id', postgresql.UUID(as_uuid=True), nullable=False, comment='Reference to inspections table'),
        sa.Column('s3_key', sa.String(500), nullable=False, comment='S3 object key'),
        sa.Column('image_url', sa.Text, nullable=False, comment='Public URL to access image'),
        sa.Column('image_type', sa.String(50), nullable=False, comment='front, back, left, right, interior, damage'),
        sa.Column('uploaded_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.text('NOW()')),
        sa.Column('created_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.text('NOW()')),
    )

    # Create foreign key if inspections table exists (optional - adjust based on your schema)
    # op.create_foreign_key('fk_inspection_images_inspection_id', 'inspection_images', 'inspections', ['inspection_id'], ['inspection_id'])

    # Create index for inspection_id lookups
    op.create_index('idx_inspection_images_inspection_id', 'inspection_images', ['inspection_id'])


def downgrade() -> None:
    # Drop inspection_images table and its indexes
    op.drop_index('idx_inspection_images_inspection_id', table_name='inspection_images')
    # op.drop_constraint('fk_inspection_images_inspection_id', 'inspection_images', type_='foreignkey')
    op.drop_table('inspection_images')

    # Drop timeout_task_id column from approval_requests
    op.drop_column('approval_requests', 'timeout_task_id')
