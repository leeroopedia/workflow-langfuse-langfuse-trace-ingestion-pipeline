"""
Trace Ingestion Pipeline Orchestrator

Orchestrates the full 7-step trace ingestion pipeline, connecting all
components together: authentication, validation, sampling, S3 upload,
queue dispatch, worker processing, and side effect dispatch.

This is the main entry point for processing an SDK batch request.
"""

import logging
import time
from dataclasses import dataclass, field
from typing import Any, Optional

from .auth.api_auth import ApiAuthService, AuthResult
from .auth.rate_limiter import RateLimiter
from .validation.schemas import (
    IngestionEvent,
    ValidationError,
    EventType,
    validate_event_batch,
)
from .sampling.trace_sampler import TraceSampler
from .storage.storage_service import StorageService
from .queue.ingestion_queue import IngestionQueue, QueueJob
from .worker.event_processor import EventProcessor, EntityType
from .side_effects.post_ingestion import SideEffectDispatcher

logger = logging.getLogger(__name__)


@dataclass
class BatchResult:
    """Result of processing a full batch of ingestion events."""

    successes: list[dict[str, Any]] = field(default_factory=list)
    errors: list[dict[str, Any]] = field(default_factory=list)
    events_sampled_out: int = 0
    events_enqueued: int = 0
    duration_ms: float = 0.0


class TraceIngestionPipeline:
    """
    Full 7-step trace ingestion pipeline.

    Connects authentication, validation, sampling, S3 upload, queue dispatch,
    worker processing, and side effect dispatch into a single cohesive workflow.

    Args:
        auth_service: API authentication service.
        rate_limiter: Rate limiter for request throttling.
        sampler: Trace sampler for deterministic sampling.
        storage: S3-compatible storage service.
        queue: Ingestion queue for async dispatch.
        processor: Worker event processor.
        side_effects: Post-ingestion side effect dispatcher.
    """

    def __init__(
        self,
        auth_service: ApiAuthService,
        rate_limiter: RateLimiter,
        sampler: TraceSampler,
        storage: StorageService,
        queue: IngestionQueue,
        processor: EventProcessor,
        side_effects: SideEffectDispatcher,
    ):
        self._auth = auth_service
        self._rate_limiter = rate_limiter
        self._sampler = sampler
        self._storage = storage
        self._queue = queue
        self._processor = processor
        self._side_effects = side_effects

    def process_batch(
        self,
        authorization_header: str,
        raw_events: list[dict],
        source: str = "api",
    ) -> BatchResult:
        """
        Process a full batch of ingestion events through all 7 steps.

        Args:
            authorization_header: HTTP Authorization header (Basic auth).
            raw_events: List of raw event dicts from the SDK batch payload.
            source: Event source ("api" or "otel").

        Returns:
            BatchResult with successes, errors, and metrics.
        """
        start = time.time()
        result = BatchResult()

        if not raw_events:
            return result

        # Step 1: Authentication and Rate Limiting
        logger.info("Step 1: Authenticating request...")
        auth_result = self._auth.authenticate(authorization_header)
        if not auth_result.valid or not auth_result.scope:
            result.errors.append({
                "id": "batch",
                "status": 401,
                "message": auth_result.error or "Authentication failed",
            })
            return result

        project_id = auth_result.scope.project_id

        if not self._rate_limiter.check(project_id):
            result.errors.append({
                "id": "batch",
                "status": 429,
                "message": "Rate limit exceeded",
            })
            return result

        logger.info(
            "Authenticated: project=%s org=%s",
            project_id,
            auth_result.scope.org_id,
        )

        # Step 2: Event Validation and Schema Parsing
        logger.info("Step 2: Validating %d events...", len(raw_events))
        valid_events, validation_errors = validate_event_batch(raw_events)

        for err in validation_errors:
            result.errors.append({
                "id": err.event_id,
                "status": err.status,
                "message": err.message,
            })

        logger.info(
            "Validation: %d valid, %d errors",
            len(valid_events),
            len(validation_errors),
        )

        # Steps 3-5: Process each valid event (sampling, S3 upload, queue dispatch)
        for event in valid_events:
            # Step 3: Trace Sampling Check
            sampling = self._sampler.check(project_id, event)
            if not sampling.is_sampled:
                result.events_sampled_out += 1
                result.successes.append({"id": event.id, "status": 201})
                continue

            # Step 4: S3 Payload Upload
            body_id = self._get_body_id(event)
            entity_type = self._get_entity_type(event)

            storage_key = self._storage.build_event_key(
                project_id=project_id,
                entity_type=entity_type,
                event_body_id=body_id,
                event_key=event.id,
            )

            try:
                event_data = self._serialize_event(event)
                self._storage.upload_json(storage_key, [event_data])
            except Exception as e:
                logger.error("S3 upload failed for event %s: %s", event.id, e)
                result.errors.append({
                    "id": event.id,
                    "status": 500,
                    "message": f"Storage upload failed: {e}",
                })
                continue

            # Step 5: Queue Dispatch
            try:
                job = self._queue.enqueue(
                    event_type=event.type.value,
                    event_body_id=body_id,
                    file_key=storage_key,
                    project_id=project_id,
                    org_id=auth_result.scope.org_id,
                    source=source,
                )
                result.events_enqueued += 1
                result.successes.append({"id": event.id, "status": 201})
            except Exception as e:
                logger.error("Queue dispatch failed for event %s: %s", event.id, e)
                result.errors.append({
                    "id": event.id,
                    "status": 500,
                    "message": f"Queue dispatch failed: {e}",
                })

        if result.events_sampled_out > 0:
            logger.info("Sampling: %d events filtered out", result.events_sampled_out)

        logger.info(
            "Batch complete: %d enqueued, %d errors",
            result.events_enqueued,
            len(result.errors),
        )

        result.duration_ms = (time.time() - start) * 1000
        return result

    def process_queue(self, max_jobs: Optional[int] = None) -> list[dict]:
        """
        Process all pending jobs in the queue (Steps 6-7).

        This simulates the worker service consuming from BullMQ.

        Args:
            max_jobs: Maximum number of jobs to process. None = all ready jobs.

        Returns:
            List of processing results.
        """
        all_results = []
        processed = 0

        while max_jobs is None or processed < max_jobs:
            job = self._queue.dequeue()
            if job is None:
                break

            # Step 6: Worker Event Processing
            logger.info("Step 6: Processing job %s...", job.id)
            results = self._processor.process_job(job)

            for proc_result in results:
                all_results.append({
                    "job_id": job.id,
                    "event_id": proc_result.event_id,
                    "entity_type": proc_result.entity_type,
                    "body_id": proc_result.body_id,
                    "success": proc_result.success,
                    "error": proc_result.error,
                })

                # Step 7: Post-Ingestion Side Effects
                if proc_result.success:
                    auth = job.payload.get("authCheck", {})
                    project_id = auth.get("projectId", "")

                    if proc_result.entity_type == EntityType.TRACE:
                        self._side_effects.dispatch_trace_upsert(
                            project_id=project_id,
                            trace_id=proc_result.body_id,
                        )
                    elif proc_result.entity_type == EntityType.OBSERVATION:
                        trace_id = self._extract_trace_id_from_job(job)
                        self._side_effects.dispatch_observation_upsert(
                            project_id=project_id,
                            trace_id=trace_id or proc_result.body_id,
                            observation_id=proc_result.body_id,
                        )

            processed += 1

        logger.info("Processed %d jobs from queue", processed)
        return all_results

    @staticmethod
    def _get_body_id(event: IngestionEvent) -> str:
        """Extract the body ID from an event."""
        body = event.body
        if hasattr(body, "id"):
            return body.id
        if isinstance(body, dict):
            return body.get("id", event.id)
        return event.id

    @staticmethod
    def _get_entity_type(event: IngestionEvent) -> str:
        """Map event type to entity type string."""
        if event.type == EventType.TRACE_CREATE:
            return "trace"
        if event.type == EventType.SCORE_CREATE:
            return "score"
        if event.type == EventType.DATASET_RUN_ITEM_CREATE:
            return "dataset_run_item"
        return "observation"

    @staticmethod
    def _serialize_event(event: IngestionEvent) -> dict:
        """Serialize an IngestionEvent to a dict for S3 upload."""
        body = event.body
        if hasattr(body, "__dataclass_fields__"):
            body_dict = {k: v for k, v in body.__dict__.items() if v is not None}
        elif isinstance(body, dict):
            body_dict = body
        else:
            body_dict = {"data": str(body)}

        return {
            "id": event.id,
            "type": event.type.value,
            "timestamp": event.timestamp,
            "body": body_dict,
        }

    @staticmethod
    def _extract_trace_id_from_job(job: QueueJob) -> Optional[str]:
        """Try to extract a trace ID from the job payload."""
        data = job.payload.get("data", {})
        return data.get("traceId")
