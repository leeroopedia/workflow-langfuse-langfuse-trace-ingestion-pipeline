"""
Step 4: S3 Payload Upload

Uploads validated event payloads to S3-compatible blob storage. This
offloads large payloads from Redis queues, keeping messages small and
improving throughput. Supports S3, Azure Blob, GCS, and MinIO backends.

The S3 path includes the project ID, entity type, body ID, and a UUID
for organized storage:
  {prefix}{projectId}/{entityType}/{eventBodyId}/{eventKey}.json

Reference: packages/shared/src/server/services/StorageService.ts
"""

import json
import logging
import os
import uuid
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Optional, Union

logger = logging.getLogger(__name__)


@dataclass
class StorageConfig:
    """Configuration for the storage backend."""

    bucket_name: str = "langfuse-events"
    endpoint: Optional[str] = None
    region: str = "us-east-1"
    access_key_id: Optional[str] = None
    secret_access_key: Optional[str] = None
    prefix: str = ""
    force_path_style: bool = False
    sse_algorithm: Optional[str] = None
    sse_kms_key_id: Optional[str] = None


class StorageService:
    """
    Abstraction for S3-compatible blob storage.

    In this reference implementation, files are written to local disk
    simulating an S3 bucket. In production Langfuse, this uses the
    AWS SDK with support for multipart uploads, server-side encryption,
    and presigned URLs.

    Args:
        config: Storage backend configuration.
        local_base_path: Local directory to simulate S3 storage.
    """

    def __init__(
        self,
        config: Optional[StorageConfig] = None,
        local_base_path: str = "/tmp/langfuse-storage",
    ):
        self._config = config or StorageConfig()
        self._base_path = Path(local_base_path) / self._config.bucket_name
        self._base_path.mkdir(parents=True, exist_ok=True)
        logger.info(
            "Initialized storage service: bucket=%s path=%s",
            self._config.bucket_name,
            self._base_path,
        )

    def upload_json(self, key: str, data: Union[list, dict]) -> str:
        """
        Upload a JSON payload to storage.

        Args:
            key: The storage key/path for the file.
            data: The JSON-serializable data to upload.

        Returns:
            The full storage key where the file was written.
        """
        file_path = self._base_path / key
        file_path.parent.mkdir(parents=True, exist_ok=True)

        serialized = json.dumps(data, default=str)
        file_path.write_text(serialized, encoding="utf-8")

        logger.debug("Uploaded JSON to %s (%d bytes)", key, len(serialized))
        return key

    def download_json(self, key: str) -> Any:
        """
        Download and parse a JSON payload from storage.

        Args:
            key: The storage key/path to download.

        Returns:
            The parsed JSON data.

        Raises:
            FileNotFoundError: If the key doesn't exist.
        """
        file_path = self._base_path / key
        if not file_path.exists():
            raise FileNotFoundError(f"Storage key not found: {key}")

        data = json.loads(file_path.read_text(encoding="utf-8"))
        logger.debug("Downloaded JSON from %s", key)
        return data

    def build_event_key(
        self,
        project_id: str,
        entity_type: str,
        event_body_id: str,
        event_key: Optional[str] = None,
    ) -> str:
        """
        Build the S3 key path for an ingestion event.

        Format: {prefix}{projectId}/{entityType}/{eventBodyId}/{eventKey}.json

        Args:
            project_id: The project ID.
            entity_type: Entity type (trace, observation, score, dataset_run_item).
            event_body_id: The body ID of the event.
            event_key: Optional event key. Generated if not provided.

        Returns:
            The constructed storage key.
        """
        if event_key is None:
            event_key = str(uuid.uuid4())

        return f"{self._config.prefix}{project_id}/{entity_type}/{event_body_id}/{event_key}.json"

    def exists(self, key: str) -> bool:
        """Check if a key exists in storage."""
        return (self._base_path / key).exists()

    def delete(self, key: str) -> bool:
        """Delete a key from storage. Returns True if deleted."""
        file_path = self._base_path / key
        if file_path.exists():
            file_path.unlink()
            return True
        return False
