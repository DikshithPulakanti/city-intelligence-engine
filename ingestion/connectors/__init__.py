"""
Base connector abstractions for the City Intelligence Engine ingestion layer.

Hierarchy
─────────
BaseConnector          – abstract: fetch_batch, to_kafka_record, kafka_key
  └─ SocrataConnector  – concrete Socrata Open Data API pagination logic
       └─ NYC311Connector, NYCPermitsConnector, NYCInspectionsConnector, Boston311Connector

TransitGTFSConnector extends BaseConnector directly (GTFS zip, not Socrata).
"""

from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod
from typing import Any

import httpx
import redis.asyncio as aioredis

from ingestion.config import Settings
from ingestion.config import settings as default_settings
from ingestion.kafka_producer import CIEKafkaProducer

__all__ = [
    "BaseConnector",
    "SocrataConnector",
]


class BaseConnector(ABC):
    """
    Abstract base for all data-source connectors.

    Subclasses must define:
    - ``topic``          — Kafka topic to produce to
    - ``redis_offset_key`` — Redis key used to persist the last-seen offset

    And implement:
    - :meth:`fetch_batch` — fetch one page of raw records
    - :meth:`to_kafka_record` — normalise a raw record into the Kafka envelope
    - :meth:`kafka_key` — optional string key for Kafka partitioning
    """

    topic: str
    redis_offset_key: str

    def __init__(
        self,
        http_client: httpx.AsyncClient,
        redis_client: aioredis.Redis,
        producer: CIEKafkaProducer,
        settings: Settings | None = None,
    ) -> None:
        self.http = http_client
        self.redis = redis_client
        self.producer = producer
        self.cfg = settings or default_settings
        self.logger = logging.getLogger(
            f"cie.ingestion.{self.__class__.__name__}"
        )

    # ── Abstract interface ────────────────────────────────────────────────────

    @abstractmethod
    async def fetch_batch(
        self,
        limit: int,
        offset_token: str | None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        """
        Fetch one page of records from the upstream source.

        Parameters
        ----------
        limit:
            Maximum number of records to fetch.
        offset_token:
            Opaque token representing the last-seen position (e.g. an ISO-8601
            timestamp or a row-count string).  ``None`` means start from the
            beginning.

        Returns
        -------
        (records, next_offset_token)
            *records* is a list of raw dicts from the API.
            *next_offset_token* is the new high-watermark to persist in Redis,
            or ``None`` if there is nothing new.
        """

    @abstractmethod
    def to_kafka_record(self, raw: dict[str, Any]) -> dict[str, Any]:
        """Normalise a raw API response dict into the Kafka message payload."""

    def kafka_key(self, record: dict[str, Any]) -> str | None:
        """Return a Kafka partition key for *record*, or ``None``."""
        return None

    # ── Redis offset management ───────────────────────────────────────────────

    async def get_offset(self) -> str | None:
        """Read the persisted offset from Redis."""
        raw = await self.redis.get(self.redis_offset_key)
        return raw.decode() if raw else None

    async def set_offset(self, offset: str) -> None:
        """Persist *offset* to Redis."""
        await self.redis.set(self.redis_offset_key, offset)

    # ── Main run loop ─────────────────────────────────────────────────────────

    async def run_once(self) -> int:
        """
        Pull all records newer than the stored offset, produce them to Kafka,
        and update the offset.

        Returns
        -------
        int
            Total number of records produced in this run.
        """
        offset = await self.get_offset()
        total_produced = 0

        while True:
            records, next_offset = await self._fetch_with_retry(
                limit=self.cfg.batch_size,
                offset_token=offset,
            )

            if not records:
                break

            for raw in records:
                record = self.to_kafka_record(raw)
                self.producer.produce(
                    topic=self.topic,
                    value=record,
                    key=self.kafka_key(record),
                )

            total_produced += len(records)
            self.logger.info(
                "Batch produced connector=%s count=%d cumulative=%d offset=%s",
                self.__class__.__name__,
                len(records),
                total_produced,
                next_offset,
            )

            if next_offset:
                await self.set_offset(next_offset)
                offset = next_offset

            # Fewer records than the page size → we have reached the tail
            if len(records) < self.cfg.batch_size:
                break

        self.producer.flush()
        self.logger.info(
            "Run complete connector=%s total_produced=%d",
            self.__class__.__name__,
            total_produced,
        )
        return total_produced

    # ── Retry wrapper ─────────────────────────────────────────────────────────

    async def _fetch_with_retry(
        self,
        limit: int,
        offset_token: str | None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        """
        Call :meth:`fetch_batch` with exponential-backoff retry.

        Retries on :class:`httpx.HTTPStatusError` (5xx / 429),
        :class:`httpx.NetworkError`, and :class:`httpx.TimeoutException`.
        Raises the last exception after *max_retries* attempts.
        """
        last_exc: Exception | None = None

        for attempt in range(self.cfg.max_retries + 1):
            try:
                return await self.fetch_batch(limit, offset_token)
            except httpx.HTTPStatusError as exc:
                # Only retry on server errors or rate-limiting
                if exc.response.status_code < 500 and exc.response.status_code != 429:
                    raise
                last_exc = exc
            except (httpx.NetworkError, httpx.TimeoutException) as exc:
                last_exc = exc

            if attempt < self.cfg.max_retries:
                delay = self.cfg.retry_base_delay_s * (2**attempt)
                self.logger.warning(
                    "Retrying attempt=%d/%d delay=%.1fs error=%s",
                    attempt + 1,
                    self.cfg.max_retries,
                    delay,
                    last_exc,
                )
                await asyncio.sleep(delay)

        raise last_exc  # type: ignore[misc]


class SocrataConnector(BaseConnector, ABC):
    """
    Base connector for Socrata Open Data API endpoints.

    Handles pagination via ``$limit`` / ``$where`` on a configurable
    *date_field*, using an ISO-8601 timestamp as the Redis offset.

    Subclasses must define:
    - ``endpoint`` — full Socrata JSON endpoint URL
    - ``date_field`` — the field name used for incremental filtering
    """

    endpoint: str
    date_field: str

    def _socrata_headers(self) -> dict[str, str]:
        headers: dict[str, str] = {"Accept": "application/json"}
        if self.cfg.nyc_opendata_app_token:
            headers["X-App-Token"] = self.cfg.nyc_opendata_app_token
        return headers

    async def fetch_batch(
        self,
        limit: int,
        offset_token: str | None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        """
        Fetch one page from the Socrata endpoint, ordered by *date_field* ASC.

        The *offset_token* is an ISO-8601 timestamp; records strictly newer
        than that timestamp are returned.
        """
        params: dict[str, Any] = {
            "$limit": limit,
            "$order": f"{self.date_field} ASC",
        }
        if offset_token:
            params["$where"] = f"{self.date_field} > '{offset_token}'"

        response = await self.http.get(
            self.endpoint,
            params=params,
            headers=self._socrata_headers(),
        )
        response.raise_for_status()

        records: list[dict[str, Any]] = response.json()
        if not records:
            return [], None

        # New high-watermark = max date_field seen in this batch
        dates = [
            r[self.date_field]
            for r in records
            if r.get(self.date_field)
        ]
        new_offset = max(dates) if dates else offset_token
        return records, new_offset
