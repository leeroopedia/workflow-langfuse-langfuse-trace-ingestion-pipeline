"""Integration tests for the full pipeline."""

import base64
import hashlib
import uuid
from datetime import datetime, timezone

from src.auth.api_auth import ApiAuthService, ApiKeyRecord
from src.auth.rate_limiter import RateLimiter
from src.sampling.trace_sampler import TraceSampler
from src.storage.storage_service import StorageService, StorageConfig
from src.queue.ingestion_queue import IngestionQueue, QueueConfig
from src.worker.event_processor import EventProcessor
from src.side_effects.post_ingestion import SideEffectDispatcher
from src.pipeline import TraceIngestionPipeline


def _setup_pipeline() -> tuple[TraceIngestionPipeline, str]:
    """Create a pipeline and return it with a valid auth header."""
    auth = ApiAuthService()
    auth.register_api_key(
        ApiKeyRecord(
            public_key="pk",
            secret_key_hash=hashlib.sha256(b"sk").hexdigest(),
            project_id="test-project",
            org_id="test-org",
        )
    )

    storage = StorageService(
        config=StorageConfig(bucket_name="test-events"),
        local_base_path="/tmp/test-langfuse-storage",
    )

    queue = IngestionQueue(
        config=QueueConfig(shard_count=1, default_delay_ms=0, date_boundary_delay_ms=0)
    )

    processor = EventProcessor(
        storage=storage,
        output_dir="/tmp/test-langfuse-processed",
    )

    pipeline = TraceIngestionPipeline(
        auth_service=auth,
        rate_limiter=RateLimiter(),
        sampler=TraceSampler(),
        storage=storage,
        queue=queue,
        processor=processor,
        side_effects=SideEffectDispatcher(),
    )

    creds = base64.b64encode(b"pk:sk").decode()
    auth_header = f"Basic {creds}"

    return pipeline, auth_header


class TestPipelineIntegration:
    def test_full_pipeline_trace(self):
        pipeline, auth_header = _setup_pipeline()

        events = [
            {
                "id": str(uuid.uuid4()),
                "type": "trace-create",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "body": {"id": "test-trace-1", "name": "integration-test"},
            }
        ]

        result = pipeline.process_batch(auth_header, events)
        assert len(result.successes) == 1
        assert len(result.errors) == 0
        assert result.events_enqueued == 1

        # Process the queue
        queue_results = pipeline.process_queue()
        assert len(queue_results) == 1
        assert queue_results[0]["success"] is True
        assert queue_results[0]["entity_type"] == "trace"

    def test_auth_failure(self):
        pipeline, _ = _setup_pipeline()

        result = pipeline.process_batch("Basic invalid", [{"id": "1", "type": "trace-create", "body": {}}])
        assert len(result.errors) == 1
        assert result.errors[0]["status"] == 401

    def test_empty_batch(self):
        pipeline, auth_header = _setup_pipeline()
        result = pipeline.process_batch(auth_header, [])
        assert len(result.successes) == 0
        assert len(result.errors) == 0
