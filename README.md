# FastAPI Template

A production-ready FastAPI template featuring structured logging with `structlog` and `python-json-logger`.

## Features

- Structured Logging: Consistent, searchable log format using `structlog`
- Request Tracing: Automatic request ID generation and context binding
- Environment-Aware: Different configurations for development and production
- JSON Output: Production-ready JSON formatted logs for log aggregation
- Performance Monitoring: Built-in request timing and metrics
- Exception Handling: Comprehensive error logging with stack traces
- Uvicorn Integration: Consistent logging format across the entire application
- FastAPI Integration: Seamless integration with FastAPI middleware system

## Quick Start

### Installation

```bash
git clone <repository-url>
cd fastapi-template
uv sync
```

### Configuration

```bash
cp .env.example .env
```

Key environment variables:

- `ENVIRONMENT`: development or production
- `LOG_LEVEL`: DEBUG, INFO, WARNING, ERROR, CRITICAL
- `HOST`: 0.0.0.0
- `PORT`: 8000
- `DATABASE_URL`: postgresql+asyncpg://postgres:postgres@localhost:5432/postgres
- `DATABASE_ECHO`: false (set to true for SQL query logging)

### Database Setup

```bash
# Run database migrations
alembic upgrade head
```

### Running

````bash
uvicorn app.main:app --port 8000 --reload```

## Usage

### Basic Logging

```python
from api.core.logging import get_logger

logger = get_logger(__name__)
logger.info("User logged in", user_id=123, username="john_doe")
logger.error("Database connection failed", error=str(exc), exc_info=True)
````

### Request Context

All logs within a request automatically include:

- `request_id`: Unique identifier for request tracing
- `method`: HTTP method
- `url`: Full request URL
- `user_agent`: Client user agent
- `client_ip`: Client IP address

### Log Output

**Development Mode** (colorized):

```
2024-01-15T10:30:00Z [info] User logged in [api.auth] user_id=123 request_id=123e4567...
```

**Production Mode** (JSON):

```json
{
  "timestamp": "2024-01-15T10:30:00Z",
  "level": "info",
  "event": "User logged in",
  "logger": "api.auth",
  "user_id": 123,
  "request_id": "123e4567-e89b-12d3-a456-426614174000"
}
```

## Testing

Run the test script:

```bash
python test_logging.py
```

Run the demo:

```bash
python demo.py
```

Test endpoints:

- `http://localhost:8080/` - Root endpoint
- `http://localhost:8080/docs` - API documentation
- `http://localhost:8080/demo/info` - Info logging demo
- `http://localhost:8080/demo/error` - Error logging demo

## Project Structure

```
fastapi-template/
├── alembic/                    # Database migrations
│   ├── env.py                  # Alembic environment configuration
│   └── versions/               # Migration files
├── api/
│   ├── core/
│   │   ├── logging.py          # Main logging configuration
│   │   └── middleware.py       # Request logging middleware
│   ├── example.py              # Example endpoints
│   └── health.py               # Health check endpoints
├── app/
│   ├── core/
│   │   └── database.py         # Database configuration and pooling
│   ├── models/
│   │   └── user.py             # Database models
│   └── main.py                 # FastAPI application entry point
├── alembic.ini                 # Alembic configuration
├── test_logging.py             # Logging test script
├── demo.py                     # Interactive demo
└── .env.example                # Environment configuration
```

## Best Practices

### Use Meaningful Messages

```python
# Good
logger.info("User registration completed", user_id=123, email="user@example.com")

# Avoid
logger.info("Success")
```

### Include Context

```python
logger.error(
    "Payment processing failed",
    order_id=order.id,
    amount=order.amount,
    error=str(exc)
)
```

### Never Log Sensitive Data

```python
# Good
logger.info("User authenticated", user_id=user.id)

# Never
logger.info("User authenticated", password=user.password)
```

## Database Management

### Alembic Migration Strategy

This template uses Alembic for database schema migrations with async SQLAlchemy support.

#### Creating Migrations

```bash
# Auto-generate migration from model changes
alembic revision --autogenerate -m "Add new table"

# Create empty migration
alembic revision -m "Custom migration"
```

#### Running Migrations

```bash
# Upgrade to latest
alembic upgrade head

# Upgrade to specific revision
alembic upgrade +1

# Downgrade one revision
alembic downgrade -1

# Show current revision
alembic current

# Show migration history
alembic history --verbose
```

#### Migration Best Practices

- Always review auto-generated migrations before applying
- Test migrations on a copy of production data
- Use descriptive migration messages
- Create separate migrations for data changes
- Never edit applied migrations

#### Example Migration

```python
"""Add user profile table

Revision ID: abc123
Revises: def456
Create Date: 2024-01-15 10:30:00.000000
"""
from alembic import op
import sqlalchemy as sa

def upgrade() -> None:
    op.create_table('user_profiles',
        sa.Column('id', sa.Integer(), nullable=False),
        sa.Column('user_id', sa.Integer(), nullable=False),
        sa.Column('bio', sa.Text(), nullable=True),
        sa.ForeignKeyConstraint(['user_id'], ['users.id'], ),
        sa.PrimaryKeyConstraint('id')
    )

def downgrade() -> None:
    op.drop_table('user_profiles')
```

### SQLAlchemy Async Pooling Strategy

The template uses optimized async connection pooling for high-performance database operations.

#### Current Configuration

```python
# app/core/database.py
engine = create_async_engine(
    DATABASE_URL,
    echo=False,
    pool_size=20,          # Connection pool size
    max_overflow=30,       # Additional connections beyond pool_size
    pool_timeout=30,       # Timeout to get connection from pool
    pool_recycle=3600,     # Recreate connections after 1 hour
    pool_pre_ping=True,    # Validate connections before use
)
```

#### Pool Configuration Options

| Parameter       | Default | Description                              |
| --------------- | ------- | ---------------------------------------- |
| `pool_size`     | 5       | Core number of connections to maintain   |
| `max_overflow`  | 10      | Additional connections when pool is full |
| `pool_timeout`  | 30      | Seconds to wait for available connection |
| `pool_recycle`  | -1      | Seconds before connection is recreated   |
| `pool_pre_ping` | False   | Test connection validity before use      |

#### Production Optimization

```python
# For high-traffic production
engine = create_async_engine(
    DATABASE_URL,
    pool_size=50,
    max_overflow=100,
    pool_timeout=10,
    pool_recycle=1800,
    pool_pre_ping=True,
    echo=False,
    query_cache_size=1200,
)
```

#### Connection Management

```python
# Manual session management
async def get_user_with_manual_session():
    async with AsyncSessionLocal() as session:
        try:
            result = await session.execute(select(User))
            await session.commit()
            return result.scalars().all()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()

# Using dependency injection (recommended)
async def get_user_with_dependency(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(User))
    return result.scalars().all()
```

#### Performance Monitoring

```python
# Monitor connection pool status
from app.core.logging import get_logger

logger = get_logger(__name__)

async def check_pool_status():
    pool = engine.pool
    logger.info(
        "Connection pool status",
        size=pool.size(),
        checked_in=pool.checkedin(),
        checked_out=pool.checkedout(),
        overflow=pool.overflow(),
        invalid=pool.invalid()
    )
```

## Configuration

| Variable                 | Default                                                          | Description                              |
| ------------------------ | ---------------------------------------------------------------- | ---------------------------------------- |
| `ENVIRONMENT`            | `development`                                                    | Environment mode                         |
| `LOG_LEVEL`              | `INFO`                                                           | Logging level                            |
| `HOST`                   | `0.0.0.0`                                                        | Server host                              |
| `PORT`                   | `8000`                                                           | Server port                              |
| `DATABASE_URL`           | `postgresql+asyncpg://postgres:postgres@localhost:5432/postgres` | Database connection string               |
| `DATABASE_ECHO`          | `false`                                                          | Enable SQL query logging                 |
| `DATABASE_POOL_SIZE`     | `20`                                                             | Core connection pool size                |
| `DATABASE_MAX_OVERFLOW`  | `30`                                                             | Additional connections beyond pool size  |
| `DATABASE_POOL_TIMEOUT`  | `30`                                                             | Timeout for getting connection (seconds) |
| `DATABASE_POOL_RECYCLE`  | `3600`                                                           | Connection recreation interval (seconds) |
| `DATABASE_POOL_PRE_PING` | `true`                                                           | Test connections before use              |

## Dependencies

- `fastapi[standard]>=0.116.1`
- `structlog>=25.4.0`
- `python-json-logger>=3.3.0`
- `uvicorn>=0.35.0`
- `sqlalchemy>=2.0.0`
- `alembic>=1.13.0`
- `psycopg>=3.1.0`
- `asyncpg>=0.29.0` (alternative PostgreSQL driver)
