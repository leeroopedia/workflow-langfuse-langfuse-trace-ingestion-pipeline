"""
Step 1: API Authentication and Rate Limiting

Authenticates incoming SDK requests using Basic Auth (public key + secret key),
resolves project scope, and enforces rate limits. API keys are cached in Redis
to minimize database lookups.

Reference: web/src/features/public-api/server/createAuthedProjectAPIRoute.ts
"""

import base64
import hashlib
import logging
import time
from dataclasses import dataclass, field
from typing import Optional

logger = logging.getLogger(__name__)


@dataclass
class AuthScope:
    """Resolved authentication scope from API key verification."""

    project_id: str
    org_id: Optional[str] = None
    access_level: str = "project"  # "project" or "scores"
    plan: Optional[str] = None


@dataclass
class AuthResult:
    """Result of API key authentication."""

    valid: bool
    scope: Optional[AuthScope] = None
    error: Optional[str] = None


@dataclass
class ApiKeyRecord:
    """Stored API key record for verification."""

    public_key: str
    secret_key_hash: str
    project_id: str
    org_id: Optional[str] = None
    access_level: str = "project"
    plan: Optional[str] = None


class ApiAuthService:
    """
    Authenticates API requests using Basic Auth credentials.

    Supports both project-scoped and organization-scoped API keys.
    Keys are cached in a local dict (simulating Redis cache) to reduce
    database lookups on repeated requests.

    Args:
        cache_ttl_seconds: How long to cache API key lookups.
    """

    def __init__(self, cache_ttl_seconds: int = 300):
        self._cache_ttl = cache_ttl_seconds
        # In-memory cache simulating Redis: key -> (record, timestamp)
        self._cache: dict[str, tuple[ApiKeyRecord, float]] = {}
        # Registered keys (simulating database)
        self._keys: dict[str, ApiKeyRecord] = {}

    def register_api_key(self, record: ApiKeyRecord) -> None:
        """Register an API key for authentication (simulates database insert)."""
        self._keys[record.public_key] = record
        logger.debug("Registered API key: %s", record.public_key)

    def authenticate(self, authorization_header: str) -> AuthResult:
        """
        Authenticate a request using the Authorization header.

        Expects Basic Auth format: "Basic <base64(publicKey:secretKey)>"

        Args:
            authorization_header: The HTTP Authorization header value.

        Returns:
            AuthResult with valid=True and scope if authenticated,
            or valid=False with error message.
        """
        if not authorization_header.startswith("Basic "):
            return AuthResult(valid=False, error="Missing Basic auth prefix")

        try:
            decoded = base64.b64decode(
                authorization_header[6:]
            ).decode("utf-8")
            public_key, secret_key = decoded.split(":", 1)
        except (ValueError, UnicodeDecodeError):
            return AuthResult(valid=False, error="Invalid Basic auth encoding")

        record = self._lookup_key(public_key)
        if record is None:
            logger.warning("Unknown API key: %s", public_key)
            return AuthResult(valid=False, error="Invalid API key")

        expected_hash = record.secret_key_hash
        actual_hash = hashlib.sha256(secret_key.encode()).hexdigest()

        if actual_hash != expected_hash:
            logger.warning("Secret key mismatch for: %s", public_key)
            return AuthResult(valid=False, error="Invalid secret key")

        scope = AuthScope(
            project_id=record.project_id,
            org_id=record.org_id,
            access_level=record.access_level,
            plan=record.plan,
        )

        logger.info(
            "Authenticated request for project=%s org=%s",
            scope.project_id,
            scope.org_id,
        )
        return AuthResult(valid=True, scope=scope)

    def _lookup_key(self, public_key: str) -> Optional[ApiKeyRecord]:
        """Look up an API key, using cache if available."""
        now = time.time()

        # Check cache
        if public_key in self._cache:
            record, cached_at = self._cache[public_key]
            if now - cached_at < self._cache_ttl:
                return record
            else:
                del self._cache[public_key]

        # Look up in "database"
        record = self._keys.get(public_key)
        if record is not None:
            self._cache[public_key] = (record, now)

        return record
