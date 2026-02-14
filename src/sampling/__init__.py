"""Deterministic trace sampling for ingestion events."""

from .trace_sampler import TraceSampler, SamplingResult

__all__ = ["TraceSampler", "SamplingResult"]
