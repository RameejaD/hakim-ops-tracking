"""
Background worker for persisting events to database and SNS.

This worker runs independently and processes events from Redis queue,
ensuring the critical request path stays fast while events are reliably stored.
"""

import asyncio
import json
import logging
import time
from typing import Optional, Awaitable, List, cast
from uuid import UUID

import redis.asyncio as redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.database import AsyncSessionLocal
from app.services.event_store import EventStoreService
from app.core.aws_messaging import publish_event_to_sns

logger = logging.getLogger(__name__)

# Redis client for event queue
_redis_client: Optional[redis.Redis] = None
# Background worker task registry
_worker_tasks: List[asyncio.Task] = []

# Event queue name
EVENT_QUEUE_KEY = "hakim:event_queue"

# FIX #2: Max retry count to prevent unbounded Redis queue growth
MAX_EVENT_RETRY_COUNT = 5
EVENT_RETRY_KEY_PREFIX = "hakim:event_retry:"

# FIX #5: Circuit breaker for SNS failures
SNS_CIRCUIT_BREAKER_THRESHOLD = 10  # Consecutive failures before opening circuit
SNS_CIRCUIT_BREAKER_TIMEOUT = 60  # Seconds to wait before retrying SNS
_sns_failure_count = 0
_sns_circuit_open_until: Optional[float] = None


async def get_redis_client() -> redis.Redis:
    """Get or create Redis client for event queue."""
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=settings.HOST,
            port=settings.PORT,
            db=settings.DB,
            decode_responses=True,
        )
    return _redis_client


async def enqueue_event(event_payload: dict, retry_count: int = 0) -> bool:
    """
    Enqueue an event for background processing.

    Called from the request path - must be FAST (< 5ms).

    Args:
        event_payload: Complete event data including metadata
        retry_count: Current retry attempt (default 0)

    Returns:
        True if enqueued successfully
    """
    try:
        client = await get_redis_client()

        # FIX #2: Add retry count to payload
        event_payload["_retry_count"] = retry_count
        event_json = json.dumps(event_payload)

        # Push to Redis list (LPUSH = add to head, RPOP = remove from tail)
        await cast(Awaitable[int], client.lpush(EVENT_QUEUE_KEY, event_json))

        logger.debug(
            f"📥 Enqueued event for background processing: {event_payload.get('event_type')} "
            f"(retry_count={retry_count})"
        )
        return True

    except Exception as e:
        logger.error(f"Failed to enqueue event: {e}", exc_info=True)
        # Don't fail the request if event queueing fails
        return False


async def process_event(event_payload: dict, db: AsyncSession) -> bool:
    """
    Process a single event: Store in DB + Publish to SNS.

    Args:
        event_payload: Event data from queue
        db: Database session

    Returns:
        True if processed successfully
    """
    # FIX #5: Declare global variables at function start
    global _sns_failure_count, _sns_circuit_open_until

    try:
        event_type = event_payload.get("event_type")
        event_data = event_payload.get("event_data")
        target_rooms = event_payload.get("target_rooms", [])
        booking_id = event_payload.get("booking_id")
        dispatch_id = event_payload.get("dispatch_id")
        actor_id = event_payload.get("actor_id")
        actor_role = event_payload.get("actor_role")

        # Parse UUIDs
        booking_uuid = UUID(booking_id) if booking_id else None
        dispatch_uuid = UUID(dispatch_id) if dispatch_id else None
        actor_uuid = UUID(actor_id) if actor_id else None

        # =========================================================
        # STEP 1: Store in PostgreSQL (Event Log)
        # =========================================================
        event_store = EventStoreService(db)
        stored_event = await event_store.store_event(
            event_type=event_type,
            event_data=event_data,
            target_rooms=target_rooms,
            booking_id=booking_uuid,
            dispatch_id=dispatch_uuid,
            actor_id=actor_uuid,
            actor_role=actor_role,
            enable_deduplication=True,
        )

        if stored_event:
            logger.info(
                f"💾 [1/2] Stored event in DB: {event_type} (event_id={stored_event.event_id})"
            )
        else:
            logger.warning(f"⚠️  Event storage skipped (duplicate): {event_type}")
            return True  # Duplicate is not an error

        # =========================================================
        # STEP 2: Publish to AWS SNS (Guaranteed delivery)
        # =========================================================
        try:
            # Build event structure for SNS
            event_for_sns = {
                "metadata": {
                    "event_id": str(stored_event.event_id),
                    "event_type": event_type,
                    "timestamp": stored_event.created_at.isoformat(),
                    "actor_id": str(actor_uuid) if actor_uuid else None,
                    "actor_role": actor_role,
                    "booking_id": str(booking_uuid) if booking_uuid else None,
                    "dispatch_id": str(dispatch_uuid) if dispatch_uuid else None,
                },
                "data": event_data,
            }

            # Publish to SNS only if not in local mode
            if not settings.EVENTS_LOCAL_MODE:
                # FIX #5: Check circuit breaker before attempting SNS publish
                current_time = time.time()

                # Check if circuit is open
                if _sns_circuit_open_until and current_time < _sns_circuit_open_until:
                    logger.warning(
                        f"⚠️  [2/2] SNS circuit breaker OPEN - skipping publish for {event_type} "
                        f"(retry in {int(_sns_circuit_open_until - current_time)}s)"
                    )
                else:
                    # Circuit closed or timeout expired - try to publish
                    if (
                        _sns_circuit_open_until
                        and current_time >= _sns_circuit_open_until
                    ):
                        logger.info(
                            "🔄 SNS circuit breaker timeout expired - attempting to close circuit"
                        )
                        _sns_circuit_open_until = None
                        _sns_failure_count = 0

                    sns_success = publish_event_to_sns(
                        event_type=event_type,
                        event_data={
                            "event": event_for_sns,
                            "target_rooms": target_rooms,
                        },
                        booking_id=booking_uuid,
                    )

                    if sns_success:
                        logger.info(f"☁️  [2/2] Published to SNS: {event_type}")
                        # Reset failure count on success
                        _sns_failure_count = 0
                    else:
                        _sns_failure_count += 1
                        logger.warning(
                            f"⚠️  [2/2] Failed to publish to SNS: {event_type} "
                            f"(failure {_sns_failure_count}/{SNS_CIRCUIT_BREAKER_THRESHOLD})"
                        )

                        # Open circuit if threshold reached
                        if _sns_failure_count >= SNS_CIRCUIT_BREAKER_THRESHOLD:
                            _sns_circuit_open_until = (
                                current_time + SNS_CIRCUIT_BREAKER_TIMEOUT
                            )
                            logger.error(
                                f"🚨 SNS circuit breaker OPENED after {SNS_CIRCUIT_BREAKER_THRESHOLD} "
                                f"consecutive failures - will retry in {SNS_CIRCUIT_BREAKER_TIMEOUT}s"
                            )
            else:
                logger.debug(
                    f"🏠 [2/2] Skipping SNS publish (local mode): {event_type}"
                )

        except Exception as e:
            logger.error(f"❌ [2/2] Failed to publish to SNS: {e}", exc_info=True)
            # SNS failure is not critical - event is already in DB
            # FIX #5: Increment failure count on exception
            _sns_failure_count += 1
            if _sns_failure_count >= SNS_CIRCUIT_BREAKER_THRESHOLD:
                _sns_circuit_open_until = time.time() + SNS_CIRCUIT_BREAKER_TIMEOUT
                logger.error(
                    f"🚨 SNS circuit breaker OPENED after {SNS_CIRCUIT_BREAKER_THRESHOLD} "
                    f"consecutive failures (exception) - will retry in {SNS_CIRCUIT_BREAKER_TIMEOUT}s"
                )

        # Commit transaction
        await db.commit()

        logger.info(f"✅ Event processed successfully: {event_type}")
        return True

    except Exception as e:
        logger.error(f"❌ Failed to process event: {e}", exc_info=True)
        await db.rollback()
        return False


async def event_persister_worker(
    worker_id: int = 1,
    batch_size: int = 10,
    poll_interval: float = 0.1,
):
    """
    Background worker that processes events from Redis queue.

    Args:
        worker_id: Worker identification number (for logging)
        batch_size: Number of events to process in one batch
        poll_interval: Seconds to wait between queue checks
    """
    logger.info(f"🚀 Event Persister Worker #{worker_id} started")

    client = await get_redis_client()

    while True:
        try:
            # Get batch of events from queue (non-blocking with timeout)
            events_batch = []

            for _ in range(batch_size):
                # RPOP with timeout (BRPOP blocks if queue empty)
                result = await cast(
                    Awaitable[List[str]], client.brpop(EVENT_QUEUE_KEY, timeout=1)
                )

                if result:
                    _, event_json = result
                    event_payload = json.loads(event_json)
                    events_batch.append(event_payload)
                else:
                    break  # Queue empty, process what we have

            if not events_batch:
                # No events in queue, sleep and retry
                await asyncio.sleep(poll_interval)
                continue

            # Process batch with database session
            # pyrefly: ignore [bad-context-manager]
            async with AsyncSessionLocal() as db:
                success_count = 0
                failed_count = 0
                max_retry_exceeded_count = 0

                for event_payload in events_batch:
                    success = await process_event(event_payload, db)

                    if success:
                        success_count += 1
                    else:
                        failed_count += 1

                        # FIX #2: Check retry count before re-enqueuing
                        retry_count = event_payload.get("_retry_count", 0)

                        if retry_count < MAX_EVENT_RETRY_COUNT:
                            # Re-enqueue failed events for retry
                            await enqueue_event(event_payload, retry_count + 1)
                            logger.warning(
                                f"⚠️ Re-enqueuing failed event (retry {retry_count + 1}/{MAX_EVENT_RETRY_COUNT}): "
                                f"{event_payload.get('event_type')}"
                            )
                        else:
                            max_retry_exceeded_count += 1
                            logger.error(
                                f"❌ Event failed after {MAX_EVENT_RETRY_COUNT} retries, discarding: "
                                f"{event_payload.get('event_type')} (event_id={event_payload.get('event_data', {}).get('event', {}).get('metadata', {}).get('event_id')})"
                            )
                            # TODO: Send to DLQ or alert system

                logger.info(
                    f"📊 Worker #{worker_id} processed batch: "
                    f"{success_count} success, {failed_count} failed, {max_retry_exceeded_count} discarded"
                )

        except asyncio.CancelledError:
            logger.info(f"🛑 Worker #{worker_id} shutting down...")
            break

        except Exception as e:
            logger.error(f"❌ Worker #{worker_id} error: {e}", exc_info=True)
            # Sleep on error to avoid tight error loop
            await asyncio.sleep(5)

    logger.info(f"✅ Worker #{worker_id} stopped")


async def start_event_persister_workers(num_workers: int = 3):
    """
    Start multiple event persister workers for parallel processing.

    Args:
        num_workers: Number of worker instances to run
    """
    global _worker_tasks

    logger.info(f"🚀 Starting {num_workers} event persister workers...")

    _worker_tasks = []
    for worker_id in range(1, num_workers + 1):
        task = asyncio.create_task(
            event_persister_worker(
                worker_id=worker_id,
                batch_size=10,
                poll_interval=0.1,
            )
        )
        _worker_tasks.append(task)
        logger.info(f"🚀 Event Persister Worker #{worker_id} started")

    logger.info("✅ Event persister workers started successfully")
    # Don't await - let them run in background


async def stop_event_persister_workers():
    """Stop all running event persister workers."""
    global _worker_tasks

    if not _worker_tasks:
        return

    for task in _worker_tasks:
        task.cancel()

    await asyncio.gather(*_worker_tasks, return_exceptions=True)
    _worker_tasks = []
    logger.info("✅ Event persister workers stopped")


if __name__ == "__main__":
    """Run standalone event persister workers."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    # Run 3 workers for high throughput
    asyncio.run(start_event_persister_workers(num_workers=3))
