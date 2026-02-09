"""
Container identity management for multi-instance coordination.

In a multi-container Docker setup, each container needs a unique identifier
to coordinate operations (e.g., ownership locking for driver reconnection).
"""

import socket
import os
import logging

logger = logging.getLogger(__name__)

# Try to get container ID from hostname (Docker sets this)
CONTAINER_ID = socket.gethostname()

# Fallback: Use environment variable or generate UUID
if not CONTAINER_ID or CONTAINER_ID == "localhost":
    CONTAINER_ID = (
        os.getenv("CONTAINER_ID") or f"container-{os.getpid()}-{socket.gethostname()}"
    )

logger.info(f"Container ID initialized: {CONTAINER_ID}")
