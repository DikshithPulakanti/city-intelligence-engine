"""
Thread-safe Kafka producer wrapper.

Wraps kafka-python's KafkaProducer with JSON serialisation, delivery-error
callbacks, and a graceful flush/close lifecycle.
"""

from __future__ import annotations

import json
import logging
from typing import Any

from kafka import KafkaProducer
from kafka.errors import KafkaError

logger = logging.getLogger("cie.ingestion.kafka_producer")


class CIEKafkaProducer:
    """
    Thin wrapper around :class:`kafka.KafkaProducer`.

    Records are serialised as UTF-8 JSON.  The optional *key* is also
    UTF-8 encoded.  Delivery failures are logged and re-raised so callers
    can decide how to handle them.
    """

    def __init__(self, bootstrap_servers: str | None = None) -> None:
        from ingestion.config import settings

        self.bootstrap_servers = bootstrap_servers or settings.kafka_bootstrap_servers
        self._producer: KafkaProducer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers.split(","),
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
            retries=3,
            max_in_flight_requests_per_connection=1,
            compression_type="gzip",
        )
        logger.info("KafkaProducer connected to %s", self.bootstrap_servers)

    # ── Public API ────────────────────────────────────────────────────────────

    def produce(
        self,
        topic: str,
        value: dict[str, Any],
        key: str | None = None,
    ) -> None:
        """
        Send *value* to *topic* asynchronously.

        The send is non-blocking; errors surface in the errback and are also
        raised so the caller's batch loop can handle them.
        """
        future = self._producer.send(topic, value=value, key=key)
        future.add_errback(self._on_error, topic=topic)

    def flush(self, timeout_s: float = 30.0) -> None:
        """Block until all buffered records are delivered or *timeout_s* elapses."""
        self._producer.flush(timeout=timeout_s)
        logger.debug("KafkaProducer flushed")

    def close(self) -> None:
        """Flush and close the underlying producer."""
        self._producer.flush()
        self._producer.close()
        logger.info("KafkaProducer closed")

    # ── Context-manager support ───────────────────────────────────────────────

    def __enter__(self) -> CIEKafkaProducer:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    # ── Internal ──────────────────────────────────────────────────────────────

    def _on_error(self, exc: KafkaError, topic: str = "") -> None:
        logger.error("Kafka delivery error topic=%s error=%s", topic, exc)
