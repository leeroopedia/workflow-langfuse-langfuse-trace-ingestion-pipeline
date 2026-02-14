"""
Step 2: Event Validation and Schema Parsing

Validates each ingestion event against its schema based on event type.
Supports 20+ event types including traces, spans, generations, agents,
tools, and scores. Normalizes usage formats from legacy OpenAI token
format to the unified usage model.

Reference: packages/shared/src/server/ingestion/types.ts
"""

import logging
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Optional, Union

logger = logging.getLogger(__name__)

# Maximum ID length (S3 key constraint)
MAX_ID_LENGTH = 800


class EventType(str, Enum):
    """All supported ingestion event types."""

    TRACE_CREATE = "trace-create"
    SCORE_CREATE = "score-create"
    EVENT_CREATE = "event-create"
    SPAN_CREATE = "span-create"
    SPAN_UPDATE = "span-update"
    GENERATION_CREATE = "generation-create"
    GENERATION_UPDATE = "generation-update"
    AGENT_CREATE = "agent-create"
    TOOL_CREATE = "tool-create"
    CHAIN_CREATE = "chain-create"
    RETRIEVER_CREATE = "retriever-create"
    EVALUATOR_CREATE = "evaluator-create"
    EMBEDDING_CREATE = "embedding-create"
    GUARDRAIL_CREATE = "guardrail-create"
    SDK_LOG = "sdk-log"
    DATASET_RUN_ITEM_CREATE = "dataset-run-item-create"
    # Legacy types for backwards compatibility
    OBSERVATION_CREATE = "observation-create"
    OBSERVATION_UPDATE = "observation-update"


# Event types that are update operations (processed after creates)
UPDATE_EVENT_TYPES = {
    EventType.GENERATION_UPDATE,
    EventType.SPAN_UPDATE,
    EventType.OBSERVATION_UPDATE,
}


@dataclass
class UsageData:
    """Normalized usage data for LLM generations."""

    input_tokens: Optional[int] = None
    output_tokens: Optional[int] = None
    total_tokens: Optional[int] = None
    unit: Optional[str] = None
    input_cost: Optional[float] = None
    output_cost: Optional[float] = None
    total_cost: Optional[float] = None


@dataclass
class TraceCreateEvent:
    """Validated trace creation event body."""

    id: str
    timestamp: Optional[str] = None
    name: Optional[str] = None
    external_id: Optional[str] = None
    input: Any = None
    output: Any = None
    session_id: Optional[str] = None
    user_id: Optional[str] = None
    environment: str = "default"
    metadata: Any = None
    release: Optional[str] = None
    version: Optional[str] = None
    public: Optional[bool] = None
    tags: Optional[list[str]] = None


@dataclass
class ObservationEvent:
    """Validated observation event body (span, generation, event, agent, tool, etc.)."""

    id: str
    trace_id: Optional[str] = None
    environment: str = "default"
    name: Optional[str] = None
    start_time: Optional[str] = None
    end_time: Optional[str] = None
    completion_start_time: Optional[str] = None
    model: Optional[str] = None
    model_parameters: Optional[dict[str, Any]] = None
    input: Any = None
    output: Any = None
    usage: Optional[UsageData] = None
    metadata: Any = None
    parent_observation_id: Optional[str] = None
    level: Optional[str] = None
    status_message: Optional[str] = None
    version: Optional[str] = None
    prompt_name: Optional[str] = None
    prompt_version: Optional[int] = None


@dataclass
class ScoreCreateEvent:
    """Validated score creation event body."""

    id: Optional[str] = None
    name: str = ""
    trace_id: Optional[str] = None
    observation_id: Optional[str] = None
    value: Union[int, float, str, None] = None
    data_type: str = "NUMERIC"
    environment: str = "default"
    comment: Optional[str] = None
    source: str = "API"
    metadata: Any = None


@dataclass
class IngestionEvent:
    """A single validated ingestion event with its wrapper metadata."""

    id: str
    type: EventType
    timestamp: str
    body: Union[TraceCreateEvent, ObservationEvent, ScoreCreateEvent, dict]
    metadata: Optional[dict] = None


@dataclass
class ValidationError:
    """Error from event validation."""

    event_id: str
    message: str
    status: int = 400


def _validate_id(value: Any) -> Optional[str]:
    """Validate an event or body ID string."""
    if value is None:
        return None
    s = str(value)
    if len(s) == 0:
        raise ValueError("ID cannot be empty")
    if len(s) > MAX_ID_LENGTH:
        raise ValueError(f"ID exceeds maximum length of {MAX_ID_LENGTH}")
    if "\r" in s:
        raise ValueError("ID cannot contain carriage return characters")
    return s


def _normalize_usage(raw: Optional[dict]) -> Optional[UsageData]:
    """
    Normalize usage data from various formats to the unified model.

    Handles:
    - Legacy OpenAI format (promptTokens/completionTokens/totalTokens)
    - Modern format (input/output/total)
    - OpenAI Completion API format (prompt_tokens/completion_tokens)
    """
    if not raw or not isinstance(raw, dict):
        return None

    # Legacy OpenAI SDK format
    if any(k in raw for k in ("promptTokens", "completionTokens", "totalTokens")):
        return UsageData(
            input_tokens=raw.get("promptTokens"),
            output_tokens=raw.get("completionTokens"),
            total_tokens=raw.get("totalTokens"),
            unit="TOKENS",
        )

    # OpenAI API response format
    if any(k in raw for k in ("prompt_tokens", "completion_tokens", "total_tokens")):
        return UsageData(
            input_tokens=raw.get("prompt_tokens"),
            output_tokens=raw.get("completion_tokens"),
            total_tokens=raw.get("total_tokens"),
            unit="TOKENS",
        )

    # Modern unified format
    return UsageData(
        input_tokens=raw.get("input"),
        output_tokens=raw.get("output"),
        total_tokens=raw.get("total"),
        unit=raw.get("unit"),
        input_cost=raw.get("inputCost"),
        output_cost=raw.get("outputCost"),
        total_cost=raw.get("totalCost"),
    )


def _validate_environment(env_name: Optional[str], is_public: bool = True) -> str:
    """Validate and normalize environment name."""
    if not env_name:
        return "default"

    name = env_name.lower().strip()
    if len(name) > 40:
        raise ValueError("Environment name exceeds maximum length of 40")

    if is_public and name.startswith("langfuse"):
        raise ValueError("Public environment names must not start with 'langfuse'")

    if not re.match(r"^[a-z0-9\-_]+$", name):
        raise ValueError(
            "Only alphanumeric lowercase characters, hyphens, and underscores are allowed"
        )

    return name


def validate_event(raw_event: dict, is_public: bool = True) -> tuple[Optional[IngestionEvent], Optional[ValidationError]]:
    """
    Validate a single raw ingestion event.

    Args:
        raw_event: Raw event dict from the SDK batch payload.
        is_public: Whether this is a public API request (affects environment validation).

    Returns:
        Tuple of (validated_event, error). One will be None.
    """
    event_id = str(raw_event.get("id", "unknown"))

    try:
        # Validate event type
        raw_type = raw_event.get("type")
        try:
            event_type = EventType(raw_type)
        except ValueError:
            return None, ValidationError(
                event_id=event_id,
                message=f"Unknown event type: {raw_type}",
            )

        timestamp = raw_event.get("timestamp", datetime.utcnow().isoformat())
        body = raw_event.get("body", {})

        if not isinstance(body, dict):
            return None, ValidationError(
                event_id=event_id,
                message="Event body must be a JSON object",
            )

        # Parse body based on event type
        if event_type == EventType.TRACE_CREATE:
            parsed_body = TraceCreateEvent(
                id=_validate_id(body.get("id")) or str(uuid.uuid4()),
                timestamp=body.get("timestamp"),
                name=body.get("name"),
                external_id=body.get("externalId"),
                input=body.get("input"),
                output=body.get("output"),
                session_id=body.get("sessionId"),
                user_id=body.get("userId"),
                environment=_validate_environment(body.get("environment"), is_public),
                metadata=body.get("metadata"),
                release=body.get("release"),
                version=body.get("version"),
                public=body.get("public"),
                tags=body.get("tags"),
            )
        elif event_type == EventType.SCORE_CREATE:
            name_val = body.get("name")
            if not name_val or not str(name_val).strip():
                return None, ValidationError(
                    event_id=event_id,
                    message="Score name is required and cannot be empty",
                )
            parsed_body = ScoreCreateEvent(
                id=body.get("id"),
                name=str(name_val),
                trace_id=body.get("traceId"),
                observation_id=body.get("observationId"),
                value=body.get("value"),
                data_type=body.get("dataType", "NUMERIC"),
                environment=_validate_environment(body.get("environment"), is_public),
                comment=body.get("comment"),
                source=body.get("source", "API"),
                metadata=body.get("metadata"),
            )
        elif event_type == EventType.SDK_LOG:
            parsed_body = {"log": body.get("log"), "id": body.get("id")}
        else:
            # All observation-type events (span, generation, event, agent, tool, etc.)
            obs_id = _validate_id(body.get("id"))
            if obs_id is None:
                return None, ValidationError(
                    event_id=event_id,
                    message="Observation event requires an id in the body",
                )
            parsed_body = ObservationEvent(
                id=obs_id,
                trace_id=body.get("traceId"),
                environment=_validate_environment(body.get("environment"), is_public),
                name=body.get("name"),
                start_time=body.get("startTime"),
                end_time=body.get("endTime"),
                completion_start_time=body.get("completionStartTime"),
                model=body.get("model"),
                model_parameters=body.get("modelParameters"),
                input=body.get("input"),
                output=body.get("output"),
                usage=_normalize_usage(body.get("usage")),
                metadata=body.get("metadata"),
                parent_observation_id=body.get("parentObservationId"),
                level=body.get("level"),
                status_message=body.get("statusMessage"),
                version=body.get("version"),
                prompt_name=body.get("promptName"),
                prompt_version=body.get("promptVersion"),
            )

        event = IngestionEvent(
            id=event_id,
            type=event_type,
            timestamp=timestamp,
            body=parsed_body,
            metadata=raw_event.get("metadata"),
        )
        return event, None

    except (ValueError, TypeError, KeyError) as e:
        return None, ValidationError(
            event_id=event_id,
            message=str(e),
        )


def validate_event_batch(
    raw_events: list[dict],
    is_public: bool = True,
) -> tuple[list[IngestionEvent], list[ValidationError]]:
    """
    Validate an entire batch of raw ingestion events.

    Events are sorted so that create events are processed before updates,
    with each group ordered by timestamp ascending.

    Args:
        raw_events: List of raw event dicts from the SDK.
        is_public: Whether this is a public API request.

    Returns:
        Tuple of (valid_events, errors).
    """
    valid_events: list[IngestionEvent] = []
    errors: list[ValidationError] = []

    for raw in raw_events:
        event, error = validate_event(raw, is_public)
        if error:
            errors.append(error)
        elif event:
            # Filter out SDK log events after logging them
            if event.type == EventType.SDK_LOG:
                logger.info("SDK Log Event: %s", event.body)
                continue
            valid_events.append(event)

    # Sort: non-update events first (by timestamp), then updates (by timestamp)
    creates = sorted(
        [e for e in valid_events if e.type not in UPDATE_EVENT_TYPES],
        key=lambda e: e.timestamp,
    )
    updates = sorted(
        [e for e in valid_events if e.type in UPDATE_EVENT_TYPES],
        key=lambda e: e.timestamp,
    )

    return creates + updates, errors
