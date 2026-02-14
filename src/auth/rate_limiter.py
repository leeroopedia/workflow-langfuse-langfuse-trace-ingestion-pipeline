"""
Rate limiting for the ingestion API.

Implements a token bucket rate limiter that can be applied per-project
and per-resource type. In Langfuse, rate limits are enforced based on
the organization's subscription plan.

Reference: web/src/features/public-api/server/createAuthedProjectAPIRoute.ts
"""

import logging
import time
from dataclasses import dataclass, field
from typing import Optional

logger = logging.getLogger(__name__)


@dataclass
class RateLimitConfig:
    """Configuration for a rate limit bucket."""

    max_requests: int = 1000
    window_seconds: float = 60.0


@dataclass
class _BucketState:
    """Internal state for a rate limit bucket."""

    tokens: float
    last_refill: float


class RateLimiter:
    """
    Token bucket rate limiter.

    Each project+resource combination gets its own bucket. Tokens refill
    at a steady rate over the configured window.

    Args:
        default_config: Default rate limit configuration for new buckets.
    """

    def __init__(self, default_config: Optional[RateLimitConfig] = None):
        self._default_config = default_config or RateLimitConfig()
        self._buckets: dict[str, _BucketState] = {}
        self._configs: dict[str, RateLimitConfig] = {}

    def configure(self, bucket_key: str, config: RateLimitConfig) -> None:
        """Set a custom rate limit for a specific bucket."""
        self._configs[bucket_key] = config

    def check(self, project_id: str, resource: str = "ingestion") -> bool:
        """
        Check if a request is allowed under the rate limit.

        Args:
            project_id: The project making the request.
            resource: The resource type (e.g., "ingestion").

        Returns:
            True if the request is allowed, False if rate limited.
        """
        key = f"{project_id}:{resource}"
        config = self._configs.get(key, self._default_config)

        now = time.time()

        if key not in self._buckets:
            self._buckets[key] = _BucketState(
                tokens=config.max_requests,
                last_refill=now,
            )

        bucket = self._buckets[key]

        # Refill tokens based on elapsed time
        elapsed = now - bucket.last_refill
        refill_rate = config.max_requests / config.window_seconds
        bucket.tokens = min(
            config.max_requests,
            bucket.tokens + elapsed * refill_rate,
        )
        bucket.last_refill = now

        if bucket.tokens >= 1.0:
            bucket.tokens -= 1.0
            return True

        logger.warning(
            "Rate limited: project=%s resource=%s", project_id, resource
        )
        return False
