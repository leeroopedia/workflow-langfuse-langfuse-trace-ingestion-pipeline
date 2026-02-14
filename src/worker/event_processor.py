"""
Step 6: Worker Event Processing

The worker service consumes events from the ingestion queue, downloads
payloads from S3, determines the entity type (trace, observation, score,
dataset_run_item), and routes to the appropriate processing pipeline.

Observations are merged and written to ClickHouse via the IngestionService.
Traces are written to both PostgreSQL and ClickHouse.

Key behaviors:
- Model matching associates observations with configured model definitions
- Cost calculation based on matched model pricing tiers
- Tool definitions and calls extracted from observation input/output

Reference: packages/shared/src/server/ingestion/processEventBatch.ts (worker side)
"""

import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

from ..storage.storage_service import StorageService
from ..queue.ingestion_queue import QueueJob

logger = logging.getLogger(__name__)


class EntityType:
    """Entity type constants matching ClickHouse table routing."""

    TRACE = "trace"
    OBSERVATION = "observation"
    SCORE = "score"
    DATASET_RUN_ITEM = "dataset_run_item"


# Mapping from event type to entity type
EVENT_TYPE_TO_ENTITY = {
    "trace-create": EntityType.TRACE,
    "event-create": EntityType.OBSERVATION,
    "span-create": EntityType.OBSERVATION,
    "span-update": EntityType.OBSERVATION,
    "generation-create": EntityType.OBSERVATION,
    "generation-update": EntityType.OBSERVATION,
    "agent-create": EntityType.OBSERVATION,
    "tool-create": EntityType.OBSERVATION,
    "chain-create": EntityType.OBSERVATION,
    "retriever-create": EntityType.OBSERVATION,
    "evaluator-create": EntityType.OBSERVATION,
    "embedding-create": EntityType.OBSERVATION,
    "guardrail-create": EntityType.OBSERVATION,
    "observation-create": EntityType.OBSERVATION,
    "observation-update": EntityType.OBSERVATION,
    "score-create": EntityType.SCORE,
    "dataset-run-item-create": EntityType.DATASET_RUN_ITEM,
}


@dataclass
class ModelMatch:
    """Result of model name matching with pricing."""

    model_id: Optional[str] = None
    model_name: Optional[str] = None
    input_price_per_token: Optional[float] = None
    output_price_per_token: Optional[float] = None
    total_price_per_token: Optional[float] = None


@dataclass
class ProcessingResult:
    """Result of processing a single event."""

    event_id: str
    entity_type: str
    body_id: str
    success: bool
    error: Optional[str] = None
    model_match: Optional[ModelMatch] = None
    cost_calculated: Optional[float] = None
    tools_extracted: int = 0


@dataclass
class ProcessingStats:
    """Aggregate stats for a batch processing run."""

    total_events: int = 0
    traces_written: int = 0
    observations_written: int = 0
    scores_written: int = 0
    dataset_items_written: int = 0
    errors: int = 0
    duration_ms: float = 0.0


class EventProcessor:
    """
    Processes ingestion events from the queue and writes to databases.

    In this reference implementation, events are written to local JSON files
    simulating ClickHouse and PostgreSQL writes. In production Langfuse,
    the IngestionService handles merging and writing via batch inserts.

    Args:
        storage: StorageService for downloading event payloads from S3.
        output_dir: Directory for writing processed events (simulating DB writes).
        model_definitions: Optional dict of model_name -> ModelMatch for pricing.
    """

    def __init__(
        self,
        storage: StorageService,
        output_dir: str = "/tmp/langfuse-processed",
        model_definitions: Optional[dict[str, ModelMatch]] = None,
    ):
        self._storage = storage
        self._output_dir = output_dir
        self._model_definitions = model_definitions or {}
        self._stats = ProcessingStats()

        import os
        os.makedirs(output_dir, exist_ok=True)

    @property
    def stats(self) -> ProcessingStats:
        return self._stats

    def process_job(self, job: QueueJob) -> list[ProcessingResult]:
        """
        Process a single queue job.

        Downloads the event payload from S3, determines entity type,
        applies model matching and cost calculation, then writes to
        the appropriate database tables.

        Args:
            job: The queue job to process.

        Returns:
            List of ProcessingResult for each event in the payload.
        """
        start = time.time()
        results: list[ProcessingResult] = []

        payload = job.payload
        data = payload.get("data", {})
        auth = payload.get("authCheck", {})

        event_type = data.get("type", "unknown")
        file_key = data.get("fileKey", "")
        event_body_id = data.get("eventBodyId", "")
        project_id = auth.get("projectId", "")

        entity_type = EVENT_TYPE_TO_ENTITY.get(event_type, EntityType.OBSERVATION)

        # Download events from S3
        try:
            events = self._storage.download_json(file_key)
            if not isinstance(events, list):
                events = [events]
        except FileNotFoundError:
            logger.error("Event payload not found in S3: %s", file_key)
            results.append(
                ProcessingResult(
                    event_id=job.id,
                    entity_type=entity_type,
                    body_id=event_body_id,
                    success=False,
                    error=f"Payload not found: {file_key}",
                )
            )
            self._stats.errors += 1
            return results

        # Process each event in the payload
        for event in events:
            result = self._process_single_event(
                event=event,
                entity_type=entity_type,
                project_id=project_id,
                job_id=job.id,
            )
            results.append(result)

            if result.success:
                self._update_stats(entity_type)
            else:
                self._stats.errors += 1

        self._stats.total_events += len(events)
        self._stats.duration_ms += (time.time() - start) * 1000

        return results

    def _process_single_event(
        self,
        event: dict,
        entity_type: str,
        project_id: str,
        job_id: str,
    ) -> ProcessingResult:
        """Process a single event from the downloaded payload."""
        body = event.get("body", event)
        event_id = event.get("id", job_id)
        body_id = body.get("id", "unknown")

        try:
            model_match = None
            cost = None
            tools_count = 0

            # Model matching for observations (generations)
            if entity_type == EntityType.OBSERVATION:
                model_name = body.get("model")
                if model_name:
                    model_match = self._match_model(model_name)
                    if model_match:
                        cost = self._calculate_cost(body, model_match)

                # Tool extraction
                tools_count = self._extract_tools(body)

            # Write to database (simulated)
            self._write_to_db(entity_type, project_id, body_id, body)

            return ProcessingResult(
                event_id=event_id,
                entity_type=entity_type,
                body_id=body_id,
                success=True,
                model_match=model_match,
                cost_calculated=cost,
                tools_extracted=tools_count,
            )

        except Exception as e:
            logger.error("Failed to process event %s: %s", event_id, e)
            return ProcessingResult(
                event_id=event_id,
                entity_type=entity_type,
                body_id=body_id,
                success=False,
                error=str(e),
            )

    def _match_model(self, model_name: str) -> Optional[ModelMatch]:
        """Match an observation's model name against configured definitions."""
        # Exact match
        if model_name in self._model_definitions:
            return self._model_definitions[model_name]

        # Case-insensitive match
        lower = model_name.lower()
        for key, match in self._model_definitions.items():
            if key.lower() == lower:
                return match

        return None

    def _calculate_cost(self, body: dict, model: ModelMatch) -> Optional[float]:
        """Calculate cost based on token usage and model pricing."""
        usage = body.get("usage")
        if not usage or not isinstance(usage, dict):
            return None

        input_tokens = usage.get("input") or usage.get("promptTokens") or 0
        output_tokens = usage.get("output") or usage.get("completionTokens") or 0

        cost = 0.0
        if model.input_price_per_token and input_tokens:
            cost += model.input_price_per_token * input_tokens
        if model.output_price_per_token and output_tokens:
            cost += model.output_price_per_token * output_tokens

        return cost if cost > 0 else None

    def _extract_tools(self, body: dict) -> int:
        """Extract tool definitions and calls from observation input/output."""
        count = 0
        for field_name in ("input", "output"):
            data = body.get(field_name)
            if isinstance(data, dict):
                if "tool_calls" in data:
                    calls = data["tool_calls"]
                    count += len(calls) if isinstance(calls, list) else 1
                if "tools" in data:
                    tools = data["tools"]
                    count += len(tools) if isinstance(tools, list) else 1
            elif isinstance(data, list):
                for item in data:
                    if isinstance(item, dict) and item.get("type") == "tool_use":
                        count += 1
        return count

    def _write_to_db(
        self,
        entity_type: str,
        project_id: str,
        body_id: str,
        body: dict,
    ) -> None:
        """
        Write an event to the database (simulated as local JSON files).

        In production, traces are written to both PostgreSQL and ClickHouse,
        while observations, scores, and dataset_run_items go to ClickHouse.
        """
        import os

        entity_dir = os.path.join(self._output_dir, project_id, entity_type)
        os.makedirs(entity_dir, exist_ok=True)

        file_path = os.path.join(entity_dir, f"{body_id}.json")

        # Merge with existing data if present (upsert behavior)
        existing = {}
        if os.path.exists(file_path):
            with open(file_path, "r") as f:
                existing = json.load(f)

        merged = {**existing, **body}
        merged["_updated_at"] = datetime.utcnow().isoformat()

        with open(file_path, "w") as f:
            json.dump(merged, f, indent=2, default=str)

        logger.debug(
            "Wrote %s/%s to %s database",
            entity_type,
            body_id,
            "PostgreSQL+ClickHouse" if entity_type == EntityType.TRACE else "ClickHouse",
        )

    def _update_stats(self, entity_type: str) -> None:
        """Update aggregate processing stats."""
        if entity_type == EntityType.TRACE:
            self._stats.traces_written += 1
        elif entity_type == EntityType.OBSERVATION:
            self._stats.observations_written += 1
        elif entity_type == EntityType.SCORE:
            self._stats.scores_written += 1
        elif entity_type == EntityType.DATASET_RUN_ITEM:
            self._stats.dataset_items_written += 1
