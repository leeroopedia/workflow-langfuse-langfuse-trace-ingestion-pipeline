"""
Step 7: Post-Ingestion Side Effects

After successful ingestion, several asynchronous side effects are triggered:

1. TraceUpsertQueue: Triggers evaluation job creation for matching eval configs
2. EntityChangeQueue: Dispatches entity change notifications for webhook delivery
3. WebhookQueue: Delivers webhooks with HMAC-SHA256 signature verification
4. DatasetRunItemUpsert: Processes dataset run item creation events

Key behaviors:
- Evaluation triggering is filtered to exclude internal traces (env starting with "langfuse-")
- TraceUpsert queue has a 30-second delay for downstream eval triggering
- Webhook delivery includes HMAC-SHA256 signature

Reference: packages/shared/src/server/redis/traceUpsert.ts
"""

import hashlib
import hmac
import json
import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Optional

logger = logging.getLogger(__name__)


class SideEffectType(str, Enum):
    """Types of post-ingestion side effects."""

    TRACE_UPSERT = "trace-upsert"
    ENTITY_CHANGE = "entity-change"
    WEBHOOK = "webhook"
    EVAL_TRIGGER = "eval-trigger"
    DATASET_RUN_ITEM_UPSERT = "dataset-run-item-upsert"


@dataclass
class SideEffect:
    """A dispatched side effect event."""

    id: str
    type: SideEffectType
    project_id: str
    trace_id: Optional[str] = None
    entity_type: Optional[str] = None
    entity_id: Optional[str] = None
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    delay_ms: int = 0
    payload: Optional[dict[str, Any]] = None
    delivered: bool = False


@dataclass
class WebhookConfig:
    """Webhook configuration for a project."""

    url: str
    secret: str
    events: list[str] = field(default_factory=lambda: ["trace.created", "observation.created"])


class SideEffectDispatcher:
    """
    Dispatches post-ingestion side effects.

    After events are written to the database, this triggers downstream
    processing including evaluation scheduling, webhook delivery, and
    entity change notifications.

    Args:
        eval_delay_ms: Delay before triggering evaluation jobs (default 30s).
        webhook_configs: Dict of project_id -> WebhookConfig for webhook delivery.
    """

    def __init__(
        self,
        eval_delay_ms: int = 30_000,
        webhook_configs: Optional[dict[str, WebhookConfig]] = None,
    ):
        self._eval_delay_ms = eval_delay_ms
        self._webhook_configs = webhook_configs or {}
        self._dispatched: list[SideEffect] = []
        self._callbacks: dict[SideEffectType, list[Callable]] = {}

    @property
    def dispatched(self) -> list[SideEffect]:
        """All dispatched side effects."""
        return list(self._dispatched)

    def register_callback(
        self, effect_type: SideEffectType, callback: Callable[[SideEffect], None]
    ) -> None:
        """Register a callback for a side effect type."""
        if effect_type not in self._callbacks:
            self._callbacks[effect_type] = []
        self._callbacks[effect_type].append(callback)

    def dispatch_trace_upsert(
        self,
        project_id: str,
        trace_id: str,
        environment: str = "default",
    ) -> list[SideEffect]:
        """
        Dispatch side effects after a trace is created/updated.

        Triggers evaluation scheduling (with delay), entity change
        notifications, and webhook delivery. Skips eval triggering
        for internal Langfuse traces.

        Args:
            project_id: The project ID.
            trace_id: The trace ID that was upserted.
            environment: The trace environment name.

        Returns:
            List of dispatched SideEffect events.
        """
        effects: list[SideEffect] = []

        # 1. TraceUpsert event (triggers eval job creation)
        is_internal = environment.startswith("langfuse-")

        if not is_internal:
            eval_effect = SideEffect(
                id=str(uuid.uuid4()),
                type=SideEffectType.EVAL_TRIGGER,
                project_id=project_id,
                trace_id=trace_id,
                delay_ms=self._eval_delay_ms,
                payload={
                    "traceId": trace_id,
                    "projectId": project_id,
                    "environment": environment,
                },
            )
            effects.append(eval_effect)
            logger.info(
                "Dispatched eval trigger for trace=%s (delay=%dms)",
                trace_id,
                self._eval_delay_ms,
            )
        else:
            logger.debug(
                "Skipping eval trigger for internal trace: env=%s", environment
            )

        # 2. Entity change notification
        entity_effect = SideEffect(
            id=str(uuid.uuid4()),
            type=SideEffectType.ENTITY_CHANGE,
            project_id=project_id,
            trace_id=trace_id,
            entity_type="trace",
            entity_id=trace_id,
            payload={
                "action": "upsert",
                "entityType": "trace",
                "entityId": trace_id,
                "projectId": project_id,
            },
        )
        effects.append(entity_effect)

        # 3. Webhook delivery
        webhook_effect = self._dispatch_webhook(
            project_id=project_id,
            event_type="trace.created",
            payload={
                "traceId": trace_id,
                "projectId": project_id,
                "environment": environment,
            },
        )
        if webhook_effect:
            effects.append(webhook_effect)

        # Store and notify
        self._dispatched.extend(effects)
        self._fire_callbacks(effects)

        return effects

    def dispatch_observation_upsert(
        self,
        project_id: str,
        trace_id: str,
        observation_id: str,
    ) -> list[SideEffect]:
        """
        Dispatch side effects after an observation is created/updated.

        Args:
            project_id: The project ID.
            trace_id: The parent trace ID.
            observation_id: The observation ID.

        Returns:
            List of dispatched SideEffect events.
        """
        effects: list[SideEffect] = []

        entity_effect = SideEffect(
            id=str(uuid.uuid4()),
            type=SideEffectType.ENTITY_CHANGE,
            project_id=project_id,
            trace_id=trace_id,
            entity_type="observation",
            entity_id=observation_id,
            payload={
                "action": "upsert",
                "entityType": "observation",
                "entityId": observation_id,
                "traceId": trace_id,
                "projectId": project_id,
            },
        )
        effects.append(entity_effect)

        webhook_effect = self._dispatch_webhook(
            project_id=project_id,
            event_type="observation.created",
            payload={
                "traceId": trace_id,
                "observationId": observation_id,
                "projectId": project_id,
            },
        )
        if webhook_effect:
            effects.append(webhook_effect)

        self._dispatched.extend(effects)
        self._fire_callbacks(effects)
        return effects

    def dispatch_dataset_run_item_upsert(
        self,
        project_id: str,
        trace_id: str,
        dataset_item_id: str,
        run_id: str,
    ) -> list[SideEffect]:
        """
        Dispatch side effects after a dataset run item is created.

        Args:
            project_id: The project ID.
            trace_id: The trace ID.
            dataset_item_id: The dataset item ID.
            run_id: The dataset run ID.

        Returns:
            List of dispatched SideEffect events.
        """
        effect = SideEffect(
            id=str(uuid.uuid4()),
            type=SideEffectType.DATASET_RUN_ITEM_UPSERT,
            project_id=project_id,
            trace_id=trace_id,
            delay_ms=30_000,  # 30s delay like TraceUpsert
            payload={
                "traceId": trace_id,
                "datasetItemId": dataset_item_id,
                "runId": run_id,
                "projectId": project_id,
            },
        )

        self._dispatched.append(effect)
        self._fire_callbacks([effect])
        return [effect]

    def _dispatch_webhook(
        self,
        project_id: str,
        event_type: str,
        payload: dict,
    ) -> Optional[SideEffect]:
        """Create a webhook delivery side effect if configured."""
        config = self._webhook_configs.get(project_id)
        if not config or event_type not in config.events:
            return None

        # Compute HMAC-SHA256 signature
        body_bytes = json.dumps(payload, sort_keys=True).encode("utf-8")
        signature = hmac.new(
            config.secret.encode("utf-8"),
            body_bytes,
            hashlib.sha256,
        ).hexdigest()

        effect = SideEffect(
            id=str(uuid.uuid4()),
            type=SideEffectType.WEBHOOK,
            project_id=project_id,
            entity_type=event_type,
            payload={
                "url": config.url,
                "event": event_type,
                "data": payload,
                "signature": f"sha256={signature}",
            },
        )

        logger.info(
            "Dispatched webhook %s to %s for project=%s",
            event_type,
            config.url,
            project_id,
        )
        return effect

    def _fire_callbacks(self, effects: list[SideEffect]) -> None:
        """Fire registered callbacks for dispatched effects."""
        for effect in effects:
            for callback in self._callbacks.get(effect.type, []):
                try:
                    callback(effect)
                except Exception as e:
                    logger.error(
                        "Callback error for %s: %s", effect.type, e
                    )
