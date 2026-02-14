"""
Langfuse Trace Ingestion Pipeline

A reference implementation of Langfuse's 7-step trace ingestion pipeline
that processes LLM application observability data from SDK clients through
authentication, validation, sampling, storage, queueing, and writing to
dual database backends (ClickHouse + PostgreSQL).
"""

__version__ = "1.0.0"
