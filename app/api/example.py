from fastapi import APIRouter, HTTPException, status, Depends
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from app.api.schemas import UserResponse, UserCreate
from app.core.database import get_db
from app.models.user import User
from app.core.logging import get_logger

# Get logger for this module
logger = get_logger(__name__)

router = APIRouter(prefix="/v1/example", tags=["examples"])


@router.get("/users", response_model=list[UserResponse])
async def get_users(db: AsyncSession = Depends(get_db)):
    """
    Get all users - demonstrates basic logging.
    """
    result = await db.execute(select(User))
    users = result.scalars().all()

    logger.info("Fetching all users", user_count=len(users))

    if not users:
        logger.debug("No users found in database")

    return users


@router.post("/users", response_model=UserResponse, status_code=status.HTTP_201_CREATED)
async def create_user(user: UserCreate, db: AsyncSession = Depends(get_db)):
    """
    Create a new user - demonstrates logging with structured data.
    """
    logger.info(
        "Creating new user",
        user_name=user.name,
        user_email=user.email,
        user_age=user.age,
    )

    # Simulate validation
    if "@" not in user.email:
        logger.warning(
            "Invalid email format provided", email=user.email, user_name=user.name
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid email format"
        )

    # Check if email already exists
    result = await db.execute(select(User).where(User.email == user.email))
    existing_user = result.scalar_one_or_none()

    if existing_user:
        logger.warning("Email already exists", email=user.email, user_name=user.name)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail="Email already registered"
        )

    # Create user
    new_user = User(name=user.name, email=user.email, age=user.age)

    db.add(new_user)
    await db.flush()  # To get the ID
    await db.refresh(new_user)

    # Get total users count
    count_result = await db.execute(select(User))
    total_users = len(count_result.scalars().all())

    logger.info(
        "User created successfully", user_id=new_user.id, total_users=total_users
    )

    return new_user


@router.get("/users/{user_id}", response_model=UserResponse)
async def get_user(user_id: int, db: AsyncSession = Depends(get_db)):
    """
    Get a specific user - demonstrates logging with context.
    """
    logger.info("Fetching user by ID", user_id=user_id)

    # Find user
    result = await db.execute(select(User).where(User.id == user_id))
    user = result.scalar_one_or_none()

    if not user:
        logger.warning("User not found", user_id=user_id)
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"User with ID {user_id} not found",
        )

    logger.debug("User found", user_id=user_id, user_name=user.name)
    return user


@router.delete("/users/{user_id}")
async def delete_user(user_id: int, db: AsyncSession = Depends(get_db)):
    """
    Delete a user - demonstrates logging with operations.
    """
    logger.info("Attempting to delete user", user_id=user_id)

    # Find user
    result = await db.execute(select(User).where(User.id == user_id))
    user = result.scalar_one_or_none()

    if not user:
        logger.warning("Cannot delete: user not found", user_id=user_id)
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"User with ID {user_id} not found",
        )

    # Remove user
    deleted_user_name = user.name
    await db.delete(user)

    # Get remaining users count
    count_result = await db.execute(select(User))
    remaining_users = len(count_result.scalars().all())

    logger.info(
        "User deleted successfully",
        user_id=user_id,
        deleted_user_name=deleted_user_name,
        remaining_users=remaining_users,
    )

    return {"message": f"User {user_id} deleted successfully"}
