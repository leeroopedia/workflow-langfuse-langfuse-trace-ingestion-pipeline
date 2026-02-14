#!/usr/bin/env python3
"""
Run the Langfuse Trace Ingestion Pipeline

Demonstrates the full 7-step trace ingestion pipeline by processing a batch
of sample LLM trace events. Can also process events from a JSON file.

Usage:
    python scripts/run_pipeline.py                          # Run with sample data
    python scripts/run_pipeline.py --input events.json      # Process from file
    python scripts/run_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_pipeline.py --help
"""

import argparse
import base64
import hashlib
import json
import logging
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.auth.api_auth import ApiAuthService, ApiKeyRecord
from src.auth.rate_limiter import RateLimiter
from src.sampling.trace_sampler import TraceSampler
from src.storage.storage_service import StorageService, StorageConfig
from src.queue.ingestion_queue import IngestionQueue, QueueConfig
from src.worker.event_processor import EventProcessor, ModelMatch
from src.side_effects.post_ingestion import SideEffectDispatcher
from src.pipeline import TraceIngestionPipeline

logger = logging.getLogger(__name__)


def create_sample_events() -> list[dict]:
    """Create a realistic batch of sample ingestion events."""
    trace_id = str(uuid.uuid4())
    span_id = str(uuid.uuid4())
    generation_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc).isoformat()

    return [
        {
            "id": str(uuid.uuid4()),
            "type": "trace-create",
            "timestamp": now,
            "body": {
                "id": trace_id,
                "name": "chat-completion",
                "userId": "user-123",
                "sessionId": "session-abc",
                "environment": "production",
                "metadata": {"framework": "langchain", "version": "0.1.0"},
                "tags": ["chat", "production"],
                "input": {"messages": [{"role": "user", "content": "Hello, how are you?"}]},
            },
        },
        {
            "id": str(uuid.uuid4()),
            "type": "span-create",
            "timestamp": now,
            "body": {
                "id": span_id,
                "traceId": trace_id,
                "name": "retrieval",
                "environment": "production",
                "startTime": now,
                "input": {"query": "Hello, how are you?"},
                "output": {"documents": ["doc1", "doc2"]},
                "metadata": {"retriever": "vector-store"},
            },
        },
        {
            "id": str(uuid.uuid4()),
            "type": "generation-create",
            "timestamp": now,
            "body": {
                "id": generation_id,
                "traceId": trace_id,
                "name": "gpt-4o-completion",
                "environment": "production",
                "startTime": now,
                "model": "gpt-4o",
                "modelParameters": {"temperature": 0.7, "max_tokens": 1024},
                "input": [
                    {"role": "system", "content": "You are a helpful assistant."},
                    {"role": "user", "content": "Hello, how are you?"},
                ],
                "output": {"role": "assistant", "content": "I'm doing well, thank you!"},
                "usage": {"input": 42, "output": 12, "total": 54, "unit": "TOKENS"},
            },
        },
        {
            "id": str(uuid.uuid4()),
            "type": "score-create",
            "timestamp": now,
            "body": {
                "name": "user-feedback",
                "traceId": trace_id,
                "value": 1,
                "dataType": "BOOLEAN",
                "comment": "Helpful response",
            },
        },
    ]


def load_config(config_path: str) -> dict:
    """Load pipeline configuration from a YAML file."""
    try:
        import yaml

        with open(config_path) as f:
            return yaml.safe_load(f)
    except ImportError:
        logger.warning("PyYAML not installed, using default configuration")
        return {}
    except FileNotFoundError:
        logger.warning("Config file not found: %s, using defaults", config_path)
        return {}


def setup_pipeline(config: dict) -> TraceIngestionPipeline:
    """Initialize all pipeline components from configuration."""
    # Authentication
    auth_service = ApiAuthService(
        cache_ttl_seconds=config.get("auth", {}).get("cache_ttl_seconds", 300)
    )

    # Register a demo API key
    secret = "sk-lf-demo-secret-key"
    auth_service.register_api_key(
        ApiKeyRecord(
            public_key="pk-lf-demo",
            secret_key_hash=hashlib.sha256(secret.encode()).hexdigest(),
            project_id="demo-project-001",
            org_id="demo-org",
            access_level="project",
            plan="pro",
        )
    )

    # Rate limiter
    rate_config = config.get("rate_limiting", {})
    rate_limiter = RateLimiter()

    # Sampler
    sampling_config = config.get("sampling", {})
    sampler = TraceSampler(sampling_config.get("projects", {}))

    # Storage
    storage_config = config.get("storage", {})
    storage = StorageService(
        config=StorageConfig(
            bucket_name=storage_config.get("bucket_name", "langfuse-events"),
            prefix=storage_config.get("prefix", ""),
        )
    )

    # Queue
    queue_config = config.get("queue", {})
    queue = IngestionQueue(
        config=QueueConfig(
            shard_count=queue_config.get("shard_count", 1),
            default_delay_ms=0,  # No delay in demo mode
            date_boundary_delay_ms=0,
        )
    )

    # Worker/Processor
    worker_config = config.get("worker", {})
    model_defs = {}
    for name, pricing in worker_config.get("model_definitions", {}).items():
        model_defs[name] = ModelMatch(
            model_name=name,
            input_price_per_token=pricing.get("input_price_per_token"),
            output_price_per_token=pricing.get("output_price_per_token"),
        )

    processor = EventProcessor(
        storage=storage,
        output_dir=worker_config.get("output_dir", "/tmp/langfuse-processed"),
        model_definitions=model_defs,
    )

    # Side Effects
    side_config = config.get("side_effects", {})
    side_effects = SideEffectDispatcher(
        eval_delay_ms=side_config.get("eval_delay_ms", 30_000)
    )

    return TraceIngestionPipeline(
        auth_service=auth_service,
        rate_limiter=rate_limiter,
        sampler=sampler,
        storage=storage,
        queue=queue,
        processor=processor,
        side_effects=side_effects,
    )


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--input", "-i",
        type=str,
        help="Path to a JSON file containing ingestion events",
    )
    parser.add_argument(
        "--config", "-c",
        type=str,
        default="config/pipeline_config.yaml",
        help="Path to pipeline configuration YAML (default: config/pipeline_config.yaml)",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging level (default: INFO)",
    )
    args = parser.parse_args()

    # Setup logging
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    logger.info("=" * 60)
    logger.info("Langfuse Trace Ingestion Pipeline")
    logger.info("=" * 60)

    # Load configuration
    config = load_config(args.config)

    # Load events
    if args.input:
        logger.info("Loading events from %s", args.input)
        with open(args.input) as f:
            raw_events = json.load(f)
        if not isinstance(raw_events, list):
            raw_events = [raw_events]
    else:
        logger.info("Using sample events (no --input specified)")
        raw_events = create_sample_events()

    logger.info("Processing %d events...", len(raw_events))

    # Setup pipeline
    pipeline = setup_pipeline(config)

    # Build auth header for demo
    credentials = base64.b64encode(b"pk-lf-demo:sk-lf-demo-secret-key").decode()
    auth_header = f"Basic {credentials}"

    # Steps 1-5: Process the batch (auth, validate, sample, S3 upload, queue)
    logger.info("-" * 40)
    logger.info("PHASE 1: Batch Processing (Steps 1-5)")
    logger.info("-" * 40)

    batch_result = pipeline.process_batch(auth_header, raw_events)

    logger.info(
        "Batch result: %d successes, %d errors, %d sampled out, %d enqueued",
        len(batch_result.successes),
        len(batch_result.errors),
        batch_result.events_sampled_out,
        batch_result.events_enqueued,
    )

    if batch_result.errors:
        for err in batch_result.errors:
            logger.error("  Error: [%s] %s", err.get("id"), err.get("message"))

    # Steps 6-7: Process the queue (worker processing, side effects)
    logger.info("-" * 40)
    logger.info("PHASE 2: Queue Processing (Steps 6-7)")
    logger.info("-" * 40)

    queue_results = pipeline.process_queue()

    for r in queue_results:
        status = "OK" if r["success"] else f"FAIL: {r['error']}"
        logger.info(
            "  Processed: %s/%s -> %s",
            r["entity_type"],
            r["body_id"],
            status,
        )

    # Summary
    stats = pipeline._processor.stats
    side_effects = pipeline._side_effects.dispatched

    logger.info("-" * 40)
    logger.info("PIPELINE COMPLETE")
    logger.info("-" * 40)
    logger.info("Processing stats:")
    logger.info("  Total events: %d", stats.total_events)
    logger.info("  Traces written: %d", stats.traces_written)
    logger.info("  Observations written: %d", stats.observations_written)
    logger.info("  Scores written: %d", stats.scores_written)
    logger.info("  Errors: %d", stats.errors)
    logger.info("  Duration: %.1fms", stats.duration_ms)
    logger.info("Side effects dispatched: %d", len(side_effects))
    for effect in side_effects:
        logger.info("  [%s] %s -> %s", effect.type.value, effect.entity_type or "trace", effect.trace_id or "N/A")

    logger.info("=" * 60)


if __name__ == "__main__":
    main()
