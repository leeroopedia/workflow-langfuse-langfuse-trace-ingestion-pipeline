"""
Step 3: Trace Sampling Check

Performs deterministic sampling using SHA-256 hashing of the trace ID.
The same trace ID always produces the same sampling decision, ensuring
consistency across retries and related events. Sampling applies to the
entire trace and all its children.

Reference: packages/shared/src/server/ingestion/sampling.ts
"""

import hashlib
import logging
from dataclasses import dataclass
from typing import Optional

from ..validation.schemas import IngestionEvent, EventType

logger = logging.getLogger(__name__)


@dataclass
class SamplingResult:
    """Result of a trace sampling check."""

    is_sampled: bool
    is_sampling_configured: bool


class TraceSampler:
    """
    Deterministic trace sampler using SHA-256 hashing.

    Projects can be configured with a sampling rate (0.0 to 1.0).
    A trace ID is hashed and the resulting value is compared against
    the rate to decide inclusion. This is consistent: the same trace
    ID always produces the same decision.

    Args:
        sampled_projects: Mapping of project_id -> sample_rate (0.0 to 1.0).
    """

    def __init__(self, sampled_projects: Optional[dict[str, float]] = None):
        self._sampled_projects = sampled_projects or {}

    def configure_project(self, project_id: str, sample_rate: float) -> None:
        """
        Set the sampling rate for a project.

        Args:
            project_id: The project to configure.
            sample_rate: Value between 0.0 (drop all) and 1.0 (keep all).
        """
        if not 0.0 <= sample_rate <= 1.0:
            raise ValueError(f"Sample rate must be between 0.0 and 1.0, got {sample_rate}")
        self._sampled_projects[project_id] = sample_rate
        logger.info("Configured sampling for project=%s rate=%.2f", project_id, sample_rate)

    def check(self, project_id: Optional[str], event: IngestionEvent) -> SamplingResult:
        """
        Check if an event should be sampled (kept) or dropped.

        Args:
            project_id: The project ID to check sampling config for.
            event: The ingestion event to extract trace ID from.

        Returns:
            SamplingResult indicating whether to keep the event.
        """
        if not project_id or project_id not in self._sampled_projects:
            return SamplingResult(is_sampled=True, is_sampling_configured=False)

        sample_rate = self._sampled_projects[project_id]

        trace_id = self._extract_trace_id(event)
        if trace_id is None:
            return SamplingResult(is_sampled=True, is_sampling_configured=True)

        is_sampled = self._is_in_sample(trace_id, sample_rate)

        if not is_sampled:
            logger.debug(
                "Event dropped by sampling: trace_id=%s project=%s rate=%.2f",
                trace_id,
                project_id,
                sample_rate,
            )

        return SamplingResult(is_sampled=is_sampled, is_sampling_configured=True)

    @staticmethod
    def _extract_trace_id(event: IngestionEvent) -> Optional[str]:
        """Extract the trace ID from an ingestion event."""
        if event.type == EventType.TRACE_CREATE:
            return getattr(event.body, "id", None)
        return getattr(event.body, "trace_id", None)

    @staticmethod
    def _is_in_sample(trace_id: str, sample_rate: float) -> bool:
        """
        Deterministic check using SHA-256 hash.

        Takes the first 8 hex characters (32 bits) of the SHA-256 hash,
        converts to a normalized value between 0 and 1, and compares
        against the sample rate.
        """
        if sample_rate <= 0.0:
            return False
        if sample_rate >= 1.0:
            return True

        hash_hex = hashlib.sha256(trace_id.encode()).hexdigest()
        hash_int = int(hash_hex[:8], 16)
        normalized = hash_int / 0xFFFFFFFF

        return normalized < sample_rate
