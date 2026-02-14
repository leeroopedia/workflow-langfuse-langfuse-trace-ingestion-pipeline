"""S3-compatible blob storage for event payloads."""

from .storage_service import StorageService, StorageConfig

__all__ = ["StorageService", "StorageConfig"]
