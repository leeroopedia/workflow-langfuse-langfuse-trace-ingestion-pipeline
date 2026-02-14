"""Tests for API authentication (Step 1)."""

import base64
import hashlib

from src.auth.api_auth import ApiAuthService, ApiKeyRecord


def _make_auth_header(public_key: str, secret_key: str) -> str:
    creds = base64.b64encode(f"{public_key}:{secret_key}".encode()).decode()
    return f"Basic {creds}"


class TestApiAuthService:
    def setup_method(self):
        self.service = ApiAuthService(cache_ttl_seconds=60)
        self.service.register_api_key(
            ApiKeyRecord(
                public_key="pk-test",
                secret_key_hash=hashlib.sha256(b"sk-test").hexdigest(),
                project_id="proj-1",
                org_id="org-1",
                access_level="project",
            )
        )

    def test_valid_auth(self):
        result = self.service.authenticate(_make_auth_header("pk-test", "sk-test"))
        assert result.valid is True
        assert result.scope.project_id == "proj-1"
        assert result.scope.org_id == "org-1"

    def test_invalid_secret(self):
        result = self.service.authenticate(_make_auth_header("pk-test", "wrong"))
        assert result.valid is False
        assert "secret key" in result.error.lower()

    def test_unknown_key(self):
        result = self.service.authenticate(_make_auth_header("pk-unknown", "sk"))
        assert result.valid is False
        assert "Invalid API key" in result.error

    def test_missing_basic_prefix(self):
        result = self.service.authenticate("Bearer token123")
        assert result.valid is False

    def test_cached_lookup(self):
        # First call populates cache
        self.service.authenticate(_make_auth_header("pk-test", "sk-test"))
        # Second call uses cache
        result = self.service.authenticate(_make_auth_header("pk-test", "sk-test"))
        assert result.valid is True
