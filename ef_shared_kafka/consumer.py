"""At-least-once consumer helper with pluggable idempotency.

Kafka delivery is at-least-once, so every consumer must dedupe. This helper
orchestrates the loop (poll -> parse -> dedupe -> handle -> record -> commit)
but stays decoupled from any specific dedupe store via the ``DedupeStore``
protocol, so each service can back it with Postgres ``live.processed_event``
or Redis without the contract library knowing about either (DIP).

Commit is manual and happens only AFTER the handler succeeds and the event is
recorded, which is what makes the processing at-least-once and idempotent.
"""

from __future__ import annotations

import logging
from typing import Any, Awaitable, Callable, Optional, Protocol

from .contracts import Envelope, parse_event
from .topics import offset_reset_for

log = logging.getLogger("ef_shared_kafka.consumer")


class DedupeStore(Protocol):
    async def seen(self, consumer: str, event_id: str) -> bool: ...

    async def record(self, consumer: str, event_id: str, session_id: str) -> None: ...


EventHandler = Callable[[str, Envelope, Any], Awaitable[None]]


class IdempotentConsumer:
    def __init__(
        self,
        *,
        bootstrap_servers: str,
        group_id: str,
        topics: list[str],
        dedupe: DedupeStore,
        client_id: Optional[str] = None,
    ):
        self._bootstrap = bootstrap_servers
        self._group_id = group_id
        self._topics = topics
        self._dedupe = dedupe
        self._client_id = client_id or group_id
        self._consumer: Optional[Any] = None
        self._stopped = False

    async def start(self) -> None:
        from aiokafka import AIOKafkaConsumer

        # All subscribed topics share the most conservative offset reset among
        # them so control topics are never silently skipped at cold start.
        resets = {offset_reset_for(t) for t in self._topics}
        auto_offset_reset = "earliest" if "earliest" in resets else "latest"

        self._consumer = AIOKafkaConsumer(
            *self._topics,
            bootstrap_servers=self._bootstrap,
            group_id=self._group_id,
            client_id=self._client_id,
            enable_auto_commit=False,
            auto_offset_reset=auto_offset_reset,
            allow_auto_create_topics=True,
        )
        await self._consumer.start()
        log.info("consumer %s subscribed to %s (reset=%s)", self._group_id, self._topics, auto_offset_reset)

    async def run(self, handler: EventHandler) -> None:
        """Consume until ``stop`` is called, dispatching each fresh event to
        ``handler(topic, envelope, data)``."""
        assert self._consumer is not None, "call start() before run()"
        import json

        async for message in self._consumer:
            if self._stopped:
                break
            topic = message.topic
            try:
                raw = json.loads(message.value.decode("utf-8"))
                envelope, data = parse_event(topic, raw)
            except Exception as exc:  # noqa: BLE001
                # Poison message: log and skip-commit so it does not block the
                # partition forever. A real DLQ is post-scope (Phase 5+).
                log.error("undecodable event on %s, skipping: %s", topic, exc)
                await self._consumer.commit()
                continue

            if await self._dedupe.seen(self._group_id, envelope.event_id):
                log.debug("duplicate %s event_id=%s, skipping", topic, envelope.event_id)
                await self._consumer.commit()
                continue

            try:
                await handler(topic, envelope, data)
            except Exception as exc:  # noqa: BLE001
                # Do NOT commit: the message is redelivered and retried. Avoids
                # silent loss; the handler must be idempotent for safety.
                log.exception("handler failed for %s event_id=%s, will retry: %s", topic, envelope.event_id, exc)
                continue

            await self._dedupe.record(self._group_id, envelope.event_id, envelope.session_id)
            await self._consumer.commit()

    async def stop(self) -> None:
        self._stopped = True
        if self._consumer is not None:
            try:
                await self._consumer.stop()
            except Exception:  # noqa: BLE001
                pass
            self._consumer = None
