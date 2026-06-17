"""Fail-open Kafka producer.

The producer NEVER raises into the main flow: if Kafka is down, a topic is
missing, or the broker came up late, the event is dropped (and counted) and
the caller continues. This preserves the project's golden rule (with the flag
off or the bus unavailable, the service behaves exactly as today).

Hardening over the naive wrapper:
- Lazy (re)connection: if the broker was not reachable at startup, ``emit``
  retries ``start`` once per call instead of dropping forever.
- ``dropped`` counter exposed for metrics, so silent loss is observable.
- ``enable_idempotence`` + ``acks=all`` to avoid producer-side duplicates.

Reliable delivery of CONTROL events (recording.ready, voice.transcription.ready,
session.*) must NOT rely on this fail-open path alone; pair it with a
transactional outbox in the owning service. Fail-open is appropriate for
high-frequency, reconstructible RESULT events.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Optional

log = logging.getLogger("ef_shared_kafka.producer")


class SafeProducer:
    def __init__(self, bootstrap_servers: str, enabled: bool, *, client_id: str = "ef-producer", **producer_kwargs: Any):
        self._bootstrap = bootstrap_servers
        self._enabled = enabled
        self._client_id = client_id
        self._producer_kwargs = producer_kwargs
        self._producer: Optional[Any] = None
        self.dropped = 0

    @property
    def connected(self) -> bool:
        return self._producer is not None

    async def start(self) -> None:
        if not self._enabled:
            log.info("KAFKA_ENABLED=false -> producer disabled")
            return
        await self._ensure_started()

    async def _ensure_started(self) -> bool:
        if self._producer is not None:
            return True
        try:
            from aiokafka import AIOKafkaProducer

            producer = AIOKafkaProducer(
                bootstrap_servers=self._bootstrap,
                client_id=self._client_id,
                acks="all",
                enable_idempotence=True,
                linger_ms=self._producer_kwargs.pop("linger_ms", 20),
                **self._producer_kwargs,
            )
            await producer.start()
            self._producer = producer
            log.info("kafka producer connected (%s)", self._bootstrap)
            return True
        except Exception as exc:  # noqa: BLE001 - fail-open by design
            log.warning("kafka producer unavailable, continuing without it: %s", exc)
            self._producer = None
            return False

    async def emit(self, topic: str, key: str, value: dict[str, Any]) -> bool:
        """Publish ``value`` keyed by ``key``. Returns True if delivered.

        Never raises: on any failure the event is dropped and counted.
        """
        if not self._enabled:
            log.debug("kafka disabled -> drop %s", topic)
            self.dropped += 1
            return False
        if self._producer is None and not await self._ensure_started():
            self.dropped += 1
            return False
        try:
            await self._producer.send_and_wait(  # type: ignore[union-attr]
                topic,
                key=key.encode("utf-8"),
                value=json.dumps(value, separators=(",", ":")).encode("utf-8"),
            )
            return True
        except Exception as exc:  # noqa: BLE001 - fail-open by design
            self.dropped += 1
            # Force a reconnect attempt on the next emit.
            try:
                if self._producer is not None:
                    await self._producer.stop()
            except Exception:  # noqa: BLE001
                pass
            self._producer = None
            log.warning("emit failed for %s (dropped=%d), event discarded: %s", topic, self.dropped, exc)
            return False

    async def stop(self) -> None:
        if self._producer is not None:
            try:
                await self._producer.stop()
            except Exception:  # noqa: BLE001
                pass
            self._producer = None
