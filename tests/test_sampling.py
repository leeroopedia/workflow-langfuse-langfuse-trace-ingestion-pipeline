"""Tests for deterministic trace sampling (Step 3)."""

import uuid
from datetime import datetime, timezone

from src.sampling.trace_sampler import TraceSampler
from src.validation.schemas import IngestionEvent, EventType, TraceCreateEvent


def _make_trace_event(trace_id: str) -> IngestionEvent:
    return IngestionEvent(
        id=str(uuid.uuid4()),
        type=EventType.TRACE_CREATE,
        timestamp=datetime.now(timezone.utc).isoformat(),
        body=TraceCreateEvent(id=trace_id),
    )


class TestTraceSampler:
    def test_no_sampling_configured(self):
        sampler = TraceSampler()
        result = sampler.check("project-1", _make_trace_event("trace-1"))
        assert result.is_sampled is True
        assert result.is_sampling_configured is False

    def test_rate_1_keeps_all(self):
        sampler = TraceSampler({"project-1": 1.0})
        for i in range(100):
            result = sampler.check("project-1", _make_trace_event(f"trace-{i}"))
            assert result.is_sampled is True

    def test_rate_0_drops_all(self):
        sampler = TraceSampler({"project-1": 0.0})
        for i in range(100):
            result = sampler.check("project-1", _make_trace_event(f"trace-{i}"))
            assert result.is_sampled is False

    def test_deterministic_same_trace_id(self):
        sampler = TraceSampler({"project-1": 0.5})
        trace_id = "deterministic-trace-id"
        results = [
            sampler.check("project-1", _make_trace_event(trace_id))
            for _ in range(10)
        ]
        # All results should be the same for the same trace ID
        assert all(r.is_sampled == results[0].is_sampled for r in results)

    def test_partial_rate_distribution(self):
        sampler = TraceSampler({"project-1": 0.5})
        total = 1000
        kept = sum(
            1
            for i in range(total)
            if sampler.check("project-1", _make_trace_event(str(uuid.uuid4()))).is_sampled
        )
        # Should be roughly 50% (within 10% tolerance)
        assert 350 < kept < 650, f"Expected ~500, got {kept}"

    def test_unconfigured_project_passes_through(self):
        sampler = TraceSampler({"other-project": 0.0})
        result = sampler.check("my-project", _make_trace_event("trace-1"))
        assert result.is_sampled is True
        assert result.is_sampling_configured is False
