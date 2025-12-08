from typing import AsyncGenerator
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker
from sqlalchemy.orm import DeclarativeBase
import os
from app.core.config import settings


# Create async engine with optimized pooling
engine = create_async_engine(
    settings.DATABASE_URL,
    echo=os.getenv("DATABASE_ECHO", "false").lower() == "true",
    pool_size=int(os.getenv("DATABASE_POOL_SIZE", "20")),
    max_overflow=int(os.getenv("DATABASE_MAX_OVERFLOW", "30")),
    pool_timeout=int(os.getenv("DATABASE_POOL_TIMEOUT", "30")),
    pool_recycle=int(os.getenv("DATABASE_POOL_RECYCLE", "3600")),
    pool_pre_ping=os.getenv("DATABASE_POOL_PRE_PING", "true").lower() == "true",
)

# Create async session maker
AsyncSessionLocal = async_sessionmaker(
    engine, class_=AsyncSession, expire_on_commit=False
)


class Base(DeclarativeBase):
    """Base class for all database models."""

    pass


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """
    Dependency to get database session.
    """
    # pyrefly: ignore  # bad-context-manager
    async with AsyncSessionLocal() as session:
        try:
            # pyrefly: ignore  # invalid-yield
            yield session
            # pyrefly: ignore  # missing-attribute
            await session.commit()
        except Exception:
            # pyrefly: ignore  # missing-attribute
            await session.rollback()
            raise
        finally:
            # pyrefly: ignore  # missing-attribute
            await session.close()
