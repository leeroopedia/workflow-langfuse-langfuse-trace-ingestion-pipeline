# Langfuse Trace Ingestion Pipeline

> Reference implementation of Langfuse's 7-step pipeline for ingesting LLM application trace data from SDK clients into dual database backends via authenticated APIs and async queue processing.

## Overview

### What is this?

This project demonstrates how [Langfuse](https://github.com/langfuse/langfuse) receives, validates, and stores observability data from LLM applications. When an AI application sends trace data (conversations, function calls, embeddings, scores), this pipeline authenticates the request, validates each event, optionally samples traces, stores payloads in blob storage, queues them for async processing, writes to databases, and triggers downstream side effects like evaluations and webhooks.

### Why use this?

Understanding the Langfuse ingestion pipeline is essential for:

- **Debugging SDK integration issues** -- see exactly how events flow from your SDK to the database
- **Building custom ingestion clients** -- understand the expected schemas and authentication flow
- **Operating Langfuse at scale** -- learn about queue sharding, sampling, and S3 offloading strategies
- **Extending the pipeline** -- know where to add custom processing steps or integrations

### When to use this?

Use this reference when you need to:

- Understand how Langfuse processes trace data end-to-end
- Debug event validation or authentication issues with SDK clients
- Learn the data flow from API request to database write
- Prototype custom ingestion or processing logic

**Example use cases:**

- Tracing a chat completion through all 7 pipeline steps
- Validating custom event schemas before sending to Langfuse
- Understanding how trace sampling affects event processing
- Learning how model matching and cost calculation work

---

## Quick Start

### Prerequisites

- Python 3.10+
- No external services required (uses local storage simulation)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-langfuse-langfuse-trace-ingestion-pipeline.git
cd workflow-langfuse-langfuse-trace-ingestion-pipeline
pip install -r requirements.txt
```

### Basic Usage

```bash
# Run the full pipeline with sample LLM trace data
python scripts/run_pipeline.py

# Process events from a JSON file
python scripts/run_pipeline.py --input my_events.json

# Use custom configuration
python scripts/run_pipeline.py --config config/pipeline_config.yaml

# Validate events without processing
python scripts/validate_events.py my_events.json
```

---

## Project Structure

```
workflow-langfuse-langfuse-trace-ingestion-pipeline/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml       # Pipeline configuration (all 7 steps)
├── src/
│   ├── __init__.py
│   ├── pipeline.py                # Pipeline orchestrator (connects all steps)
│   ├── auth/                      # Step 1: Authentication & Rate Limiting
│   │   ├── __init__.py
│   │   ├── api_auth.py            # Basic Auth with cached key lookup
│   │   └── rate_limiter.py        # Token bucket rate limiter
│   ├── validation/                # Step 2: Event Validation & Schema Parsing
│   │   ├── __init__.py
│   │   └── schemas.py             # 20+ event type schemas with usage normalization
│   ├── sampling/                  # Step 3: Trace Sampling
│   │   ├── __init__.py
│   │   └── trace_sampler.py       # Deterministic SHA-256 based sampling
│   ├── storage/                   # Step 4: S3 Payload Upload
│   │   ├── __init__.py
│   │   └── storage_service.py     # S3-compatible blob storage abstraction
│   ├── queue/                     # Step 5: Queue Dispatch
│   │   ├── __init__.py
│   │   └── ingestion_queue.py     # Sharded queue with consistent hashing
│   ├── worker/                    # Step 6: Worker Event Processing
│   │   ├── __init__.py
│   │   └── event_processor.py     # Event processing with model matching & cost calc
│   └── side_effects/              # Step 7: Post-Ingestion Side Effects
│       ├── __init__.py
│       └── post_ingestion.py      # Eval triggering, webhooks, entity changes
├── scripts/
│   ├── run_pipeline.py            # Main entry point with sample data
│   └── validate_events.py         # Event validation utility
└── tests/
    ├── __init__.py
    ├── test_auth.py               # Authentication tests
    ├── test_validation.py         # Schema validation tests
    ├── test_sampling.py           # Sampling determinism tests
    └── test_pipeline.py           # End-to-end integration tests
```

**Why this structure?** The pipeline is organized by its 7 execution steps, each in a separate module. This mirrors how Langfuse's codebase separates concerns across `web/` (Steps 1-5 API handling) and `worker/` (Steps 6-7 async processing), making it easy to trace the data flow from SDK request to database write.

---

## Configuration

All 7 steps can be configured via `config/pipeline_config.yaml` or environment variables.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `auth.cache_ttl_seconds` | How long to cache API key lookups | `300` |
| `rate_limiting.max_requests_per_minute` | Rate limit per project | `1000` |
| `sampling.projects` | Map of project_id to sample rate (0.0-1.0) | `{}` (no sampling) |
| `storage.bucket_name` | S3 bucket for event payloads | `langfuse-events` |
| `queue.shard_count` | Number of queue shards for load distribution | `1` |
| `queue.default_delay_ms` | Delay before processing (dedup window) | `5000` |
| `worker.model_definitions` | Model names with per-token pricing | See config file |
| `side_effects.eval_delay_ms` | Delay before triggering evaluations | `30000` |

---

## Detailed Usage

### The 7 Pipeline Steps

**Step 1 -- API Authentication & Rate Limiting**

The SDK sends an HTTP POST with `Authorization: Basic <base64(publicKey:secretKey)>`. The server verifies the key pair, resolves the project scope, and checks rate limits.

**Step 2 -- Event Validation & Schema Parsing**

Each event in the batch is validated against its Zod-equivalent schema. Supports 20+ event types: traces, spans, generations, agents, tools, scores, and more. Legacy OpenAI usage formats are normalized to the unified model.

**Step 3 -- Trace Sampling Check**

For projects with sampling configured, a deterministic SHA-256 hash of the trace ID decides inclusion. The same trace ID always produces the same decision, ensuring consistency across retries.

**Step 4 -- S3 Payload Upload**

Validated event payloads are uploaded to S3-compatible storage, keyed by `{projectId}/{entityType}/{bodyId}/{eventKey}.json`. This offloads large payloads from the Redis queue.

**Step 5 -- Queue Dispatch**

Events are dispatched to sharded ingestion queues. Sharding uses consistent hashing on `projectId-eventBodyId`. A 5-second default delay prevents duplicate processing from concurrent events. Around UTC midnight, the full delay is applied for date boundary handling.

**Step 6 -- Worker Event Processing**

The worker downloads payloads from S3, determines entity type (trace/observation/score), applies model matching for cost calculation, extracts tool definitions, and writes to databases (ClickHouse + PostgreSQL).

**Step 7 -- Post-Ingestion Side Effects**

After ingestion, the pipeline triggers: evaluation job creation (with 30s delay), entity change notifications for webhooks (with HMAC-SHA256 signatures), and dataset run item upsert processing. Internal Langfuse traces (environment starting with "langfuse-") skip evaluation triggering.

### Processing Custom Events

Create a JSON file with your events:

```json
[
  {
    "id": "evt-1",
    "type": "trace-create",
    "timestamp": "2024-01-15T10:00:00Z",
    "body": {
      "id": "my-trace-id",
      "name": "chat-completion",
      "userId": "user-123",
      "input": {"messages": [{"role": "user", "content": "Hello"}]}
    }
  },
  {
    "id": "evt-2",
    "type": "generation-create",
    "timestamp": "2024-01-15T10:00:01Z",
    "body": {
      "id": "my-generation-id",
      "traceId": "my-trace-id",
      "model": "gpt-4o",
      "input": [{"role": "user", "content": "Hello"}],
      "output": {"role": "assistant", "content": "Hi there!"},
      "usage": {"input": 10, "output": 5, "total": 15, "unit": "TOKENS"}
    }
  }
]
```

Then run:

```bash
python scripts/run_pipeline.py --input my_events.json --log-level DEBUG
```

---

## Development

### Running Tests

```bash
pip install pytest
pytest tests/ -v
```

### Code Style

The codebase follows standard Python conventions with type hints on all function signatures and docstrings on all public classes and methods.

---

## References

- [Langfuse GitHub Repository](https://github.com/langfuse/langfuse) -- Source implementation
- [Langfuse Documentation](https://langfuse.com/docs) -- Official docs
- [Langfuse Tracing Guide](https://langfuse.com/docs/tracing) -- Tracing concepts
- [Langfuse Python SDK](https://github.com/langfuse/langfuse-python) -- Python client
- [Langfuse JS/TS SDK](https://github.com/langfuse/langfuse-js) -- JavaScript client

---

## License

This reference implementation is provided for educational purposes. The original Langfuse codebase is licensed under the [Langfuse License](https://github.com/langfuse/langfuse/blob/main/LICENSE).
