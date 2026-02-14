"""Tests for event validation and schema parsing (Step 2)."""

import uuid
from datetime import datetime, timezone

from src.validation.schemas import (
    EventType,
    validate_event,
    validate_event_batch,
)


def _make_event(event_type: str, body: dict) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "type": event_type,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "body": body,
    }


class TestValidateEvent:
    def test_valid_trace_create(self):
        event, error = validate_event(
            _make_event("trace-create", {"id": "trace-1", "name": "test"})
        )
        assert error is None
        assert event is not None
        assert event.type == EventType.TRACE_CREATE

    def test_valid_generation_create(self):
        event, error = validate_event(
            _make_event("generation-create", {
                "id": "gen-1",
                "traceId": "trace-1",
                "model": "gpt-4o",
                "usage": {"input": 10, "output": 5, "total": 15},
            })
        )
        assert error is None
        assert event is not None
        assert event.type == EventType.GENERATION_CREATE

    def test_unknown_event_type(self):
        event, error = validate_event(
            _make_event("unknown-type", {"id": "x"})
        )
        assert event is None
        assert error is not None
        assert "Unknown event type" in error.message

    def test_missing_observation_id(self):
        event, error = validate_event(
            _make_event("span-create", {"name": "no-id"})
        )
        assert event is None
        assert error is not None
        assert "requires an id" in error.message

    def test_id_too_long(self):
        event, error = validate_event(
            _make_event("trace-create", {"id": "x" * 801})
        )
        assert event is None
        assert error is not None
        assert "maximum length" in error.message

    def test_legacy_usage_normalization(self):
        event, error = validate_event(
            _make_event("generation-create", {
                "id": "gen-legacy",
                "usage": {
                    "promptTokens": 100,
                    "completionTokens": 50,
                    "totalTokens": 150,
                },
            })
        )
        assert error is None
        assert event is not None
        usage = event.body.usage
        assert usage.input_tokens == 100
        assert usage.output_tokens == 50
        assert usage.unit == "TOKENS"

    def test_score_requires_name(self):
        event, error = validate_event(
            _make_event("score-create", {"traceId": "t1", "value": 1})
        )
        assert event is None
        assert error is not None
        assert "name" in error.message.lower()

    def test_invalid_environment_name(self):
        event, error = validate_event(
            _make_event("trace-create", {
                "id": "t1",
                "environment": "langfuse-internal",
            })
        )
        assert event is None
        assert error is not None
        assert "langfuse" in error.message.lower()


class TestValidateBatch:
    def test_sorts_creates_before_updates(self):
        events = [
            _make_event("generation-update", {"id": "g1"}),
            _make_event("trace-create", {"id": "t1"}),
            _make_event("span-create", {"id": "s1"}),
        ]
        valid, errors = validate_event_batch(events)
        assert len(valid) == 3
        assert valid[0].type == EventType.TRACE_CREATE
        assert valid[1].type == EventType.SPAN_CREATE
        assert valid[2].type == EventType.GENERATION_UPDATE

    def test_filters_sdk_log_events(self):
        events = [
            _make_event("sdk-log", {"log": "debug info"}),
            _make_event("trace-create", {"id": "t1"}),
        ]
        valid, errors = validate_event_batch(events)
        assert len(valid) == 1
        assert valid[0].type == EventType.TRACE_CREATE

    def test_mixed_valid_and_invalid(self):
        events = [
            _make_event("trace-create", {"id": "t1"}),
            _make_event("bad-type", {"id": "x"}),
        ]
        valid, errors = validate_event_batch(events)
        assert len(valid) == 1
        assert len(errors) == 1
