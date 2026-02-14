"""
Step 5: Queue Dispatch

Dispatches validated events to sharded ingestion queues for async processing
by the worker service. Uses consistent hashing on project ID to distribute
load across multiple queue shards.

In Langfuse, this uses BullMQ with Redis. This reference implementation
uses an in-memory queue with the same sharding logic.

Key behaviors:
- Queue sharding via LANGFUSE_INGESTION_QUEUE_SHARD_COUNT
- 5-second default delay to prevent duplicate processing
- Full delay applied around UTC midnight (23:45-00:15) for date boundary events
- Exponential backoff retry (6 attempts, 5s base delay)

Reference: packages/shared/src/server/redis/ingestionQueue.ts
"""

import hashlib
import logging
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Optional

logger = logging.getLogger(__name__)


@dataclass
class QueueConfig:
    """Configuration for the ingestion queue."""

    shard_count: int = 1
    default_delay_ms: int = 5000
    date_boundary_delay_ms: int = 30000
    max_attempts: int = 6
    backoff_base_ms: int = 5000
    remove_on_complete: bool = True
    remove_on_fail_count: int = 100_000


@dataclass
class QueueJob:
    """A job in the ingestion queue."""

    id: str
    timestamp: datetime
    payload: dict[str, Any]
    shard_index: int = 0
    delay_ms: int = 0
    attempts: int = 0
    max_attempts: int = 6
    created_at: float = field(default_factory=time.time)

    @property
    def is_ready(self) -> bool:
        """Check if the job's delay has elapsed."""
        elapsed_ms = (time.time() - self.created_at) * 1000
        return elapsed_ms >= self.delay_ms


class IngestionQueue:
    """
    Sharded in-memory ingestion queue.

    Simulates BullMQ's sharded queue behavior. Events are distributed
    across shards using consistent hashing on a sharding key
    (typically projectId-eventBodyId).

    Args:
        config: Queue configuration.
    """

    def __init__(self, config: Optional[QueueConfig] = None):
        self._config = config or QueueConfig()
        self._shards: dict[int, deque[QueueJob]] = {
            i: deque() for i in range(self._config.shard_count)
        }
        self._total_enqueued = 0
        self._total_processed = 0
        logger.info(
            "Initialized ingestion queue with %d shards", self._config.shard_count
        )

    @property
    def shard_count(self) -> int:
        return self._config.shard_count

    @property
    def total_enqueued(self) -> int:
        return self._total_enqueued

    @property
    def total_pending(self) -> int:
        return sum(len(shard) for shard in self._shards.values())

    def get_shard_index(self, sharding_key: str) -> int:
        """
        Determine which shard a key belongs to using consistent hashing.

        Args:
            sharding_key: The key to hash (typically "projectId-eventBodyId").

        Returns:
            The shard index (0 to shard_count-1).
        """
        hash_val = int(hashlib.md5(sharding_key.encode()).hexdigest(), 16)
        return hash_val % self._config.shard_count

    def compute_delay(
        self,
        delay_override: Optional[int] = None,
        source: str = "api",
    ) -> int:
        """
        Compute the appropriate delay for a job.

        Around UTC midnight (23:45-00:15), the full configured delay is
        used to handle date boundary events. Otherwise, a 5-second minimum
        is applied for API events (0 for OTel).

        Args:
            delay_override: Explicit delay in ms. Used if provided.
            source: Event source ("api" or "otel").

        Returns:
            Delay in milliseconds.
        """
        if delay_override is not None:
            return delay_override

        now = datetime.now(timezone.utc)
        hours, minutes = now.hour, now.minute

        if (hours == 23 and minutes >= 45) or (hours == 0 and minutes <= 15):
            return self._config.date_boundary_delay_ms

        if source == "otel":
            return 0

        return min(self._config.default_delay_ms, self._config.date_boundary_delay_ms)

    def enqueue(
        self,
        event_type: str,
        event_body_id: str,
        file_key: str,
        project_id: str,
        org_id: Optional[str] = None,
        delay_ms: Optional[int] = None,
        source: str = "api",
        forward_to_events_table: Optional[bool] = None,
    ) -> QueueJob:
        """
        Enqueue an ingestion event for async processing.

        Args:
            event_type: The event type string.
            event_body_id: The body ID of the event.
            file_key: The S3 file key where the event payload is stored.
            project_id: The project ID (used for sharding).
            org_id: Optional organization ID.
            delay_ms: Optional explicit delay override.
            source: Event source for delay calculation.
            forward_to_events_table: Whether to forward to the events table.

        Returns:
            The created QueueJob.
        """
        actual_delay = self.compute_delay(delay_ms, source)
        sharding_key = f"{project_id}-{event_body_id}"
        shard_index = self.get_shard_index(sharding_key)

        job = QueueJob(
            id=str(uuid.uuid4()),
            timestamp=datetime.now(timezone.utc),
            payload={
                "data": {
                    "type": event_type,
                    "eventBodyId": event_body_id,
                    "fileKey": file_key,
                    "forwardToEventsTable": forward_to_events_table,
                },
                "authCheck": {
                    "projectId": project_id,
                    "orgId": org_id,
                },
            },
            shard_index=shard_index,
            delay_ms=actual_delay,
            max_attempts=self._config.max_attempts,
        )

        self._shards[shard_index].append(job)
        self._total_enqueued += 1

        logger.debug(
            "Enqueued job %s to shard %d (delay=%dms)",
            job.id,
            shard_index,
            actual_delay,
        )
        return job

    def dequeue(self, shard_index: Optional[int] = None) -> Optional[QueueJob]:
        """
        Dequeue the next ready job from a shard or any shard.

        Args:
            shard_index: Specific shard to dequeue from. If None, checks all shards.

        Returns:
            The next ready job, or None if no jobs are ready.
        """
        shards_to_check = (
            [shard_index] if shard_index is not None else range(self._config.shard_count)
        )

        for idx in shards_to_check:
            shard = self._shards.get(idx, deque())
            if shard and shard[0].is_ready:
                job = shard.popleft()
                self._total_processed += 1
                return job

        return None

    def get_shard_sizes(self) -> dict[int, int]:
        """Get the current size of each shard."""
        return {i: len(shard) for i, shard in self._shards.items()}
