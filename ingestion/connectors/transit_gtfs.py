"""
MTA GTFS static feed connector.

Downloads the MTA NYC Subway GTFS zip archive, parses ``stops.txt`` and
builds a ``stop_id → [route_id, …]`` mapping from ``trips.txt`` and
``stop_times.txt``, then produces one Kafka message per stop.

Topic   : raw-transit
Offset  : HTTP ``ETag`` / ``Last-Modified`` header cached in Redis —
          the feed is only re-processed when the upstream file changes.

GTFS URL (configurable via GTFS_URL env var):
    http://web.mta.info/developers/data/nyct/subway/google_transit.zip
"""

from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import zipfile
from collections import defaultdict
from typing import Any

import httpx
import redis.asyncio as aioredis

from ingestion.config import Settings
from ingestion.connectors import BaseConnector
from ingestion.kafka_producer import CIEKafkaProducer

logger = logging.getLogger("cie.ingestion.TransitGTFSConnector")


class GTFSStop:
    """Lightweight container for a parsed GTFS stop row."""

    __slots__ = (
        "stop_id",
        "stop_name",
        "stop_lat",
        "stop_lon",
        "route_ids",
    )

    def __init__(
        self,
        stop_id: str,
        stop_name: str,
        stop_lat: str,
        stop_lon: str,
        route_ids: list[str],
    ) -> None:
        self.stop_id = stop_id
        self.stop_name = stop_name
        self.stop_lat = stop_lat
        self.stop_lon = stop_lon
        self.route_ids = route_ids


def _parse_gtfs(zip_bytes: bytes) -> list[GTFSStop]:
    """
    Parse a GTFS zip archive and return a list of :class:`GTFSStop` objects
    enriched with the routes that serve each stop.

    Steps
    -----
    1. Parse ``trips.txt``      → trip_id → route_id
    2. Parse ``stop_times.txt`` → stop_id → {trip_id, …}
    3. Combine (1) + (2)        → stop_id → {route_id, …}
    4. Parse ``stops.txt``      → build GTFSStop with route set attached
    """
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        names = zf.namelist()

        def read_csv(filename: str) -> list[dict[str, str]]:
            # Some GTFS zips nest files inside a subdirectory
            match = next((n for n in names if n.endswith(filename)), None)
            if match is None:
                logger.warning("GTFS file not found: %s", filename)
                return []
            with zf.open(match) as fh:
                content = fh.read().decode("utf-8-sig")
            return list(csv.DictReader(io.StringIO(content)))

        # trips.txt: trip_id → route_id
        trip_to_route: dict[str, str] = {
            row["trip_id"]: row["route_id"]
            for row in read_csv("trips.txt")
            if row.get("trip_id") and row.get("route_id")
        }

        # stop_times.txt: stop_id → set of route_ids (via trip_id lookup)
        stop_routes: dict[str, set[str]] = defaultdict(set)
        for row in read_csv("stop_times.txt"):
            stop_id = row.get("stop_id", "").strip()
            trip_id = row.get("trip_id", "").strip()
            if stop_id and trip_id and trip_id in trip_to_route:
                stop_routes[stop_id].add(trip_to_route[trip_id])

        # stops.txt: build final stop list
        stops: list[GTFSStop] = []
        for row in read_csv("stops.txt"):
            stop_id = row.get("stop_id", "").strip()
            if not stop_id:
                continue
            stops.append(
                GTFSStop(
                    stop_id=stop_id,
                    stop_name=row.get("stop_name", ""),
                    stop_lat=row.get("stop_lat", ""),
                    stop_lon=row.get("stop_lon", ""),
                    route_ids=sorted(stop_routes.get(stop_id, set())),
                )
            )

    logger.info("Parsed GTFS: %d stops", len(stops))
    return stops


class TransitGTFSConnector(BaseConnector):
    """
    Downloads and parses an MTA GTFS static feed, producing one Kafka record
    per transit stop.  Uses the HTTP ``ETag`` to avoid redundant reprocessing.
    """

    topic: str = "raw-transit"
    redis_offset_key: str = "offset:transit_gtfs"

    # Redis key for the cached ETag / Last-Modified value
    _ETAG_KEY: str = "gtfs:etag"

    def __init__(
        self,
        http_client: httpx.AsyncClient,
        redis_client: aioredis.Redis,
        producer: CIEKafkaProducer,
        settings: Settings | None = None,
    ) -> None:
        super().__init__(http_client, redis_client, producer, settings)
        self._gtfs_url: str = self.cfg.gtfs_url

    # ── BaseConnector interface ───────────────────────────────────────────────

    async def fetch_batch(
        self,
        limit: int,
        offset_token: str | None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        """
        Download the GTFS zip and return all stops as raw dicts.

        *limit* and *offset_token* are not used for GTFS (the feed is always
        a full snapshot), but the signature conforms to :class:`BaseConnector`.
        """
        cached_etag = await self._get_cached_etag()

        headers: dict[str, str] = {}
        if cached_etag:
            headers["If-None-Match"] = cached_etag

        response = await self.http.get(
            self._gtfs_url,
            headers=headers,
            follow_redirects=True,
        )

        if response.status_code == 304:
            self.logger.info("GTFS feed unchanged (304 Not Modified) — skipping")
            return [], None

        response.raise_for_status()

        new_etag = response.headers.get("ETag") or response.headers.get(
            "Last-Modified"
        )
        if new_etag:
            await self._set_cached_etag(new_etag)

        stops = await asyncio.get_event_loop().run_in_executor(
            None, _parse_gtfs, response.content
        )

        raw_records: list[dict[str, Any]] = [
            {
                "stop_id": s.stop_id,
                "stop_name": s.stop_name,
                "stop_lat": s.stop_lat,
                "stop_lon": s.stop_lon,
                "route_ids": json.dumps(s.route_ids),
                "city": "New York",
            }
            for s in stops
        ]

        return raw_records, new_etag

    def to_kafka_record(self, raw: dict[str, Any]) -> dict[str, Any]:
        """Pass through the already-normalised stop dict."""
        return {
            "stop_id": raw.get("stop_id"),
            "stop_name": raw.get("stop_name"),
            "stop_lat": raw.get("stop_lat"),
            "stop_lon": raw.get("stop_lon"),
            "route_ids": raw.get("route_ids"),
            "city": raw.get("city", "New York"),
            "_source": "mta_gtfs_static",
        }

    def kafka_key(self, record: dict[str, Any]) -> str | None:
        return record.get("stop_id")

    # ── Override run_once — GTFS is a full snapshot, not incremental pages ────

    async def run_once(self) -> int:
        """
        Download the GTFS feed (if changed), produce all stops, and return
        the total number of records produced.
        """
        records, new_offset = await self._fetch_with_retry(
            limit=0,       # unused for GTFS
            offset_token=None,
        )

        if not records:
            return 0

        for raw in records:
            record = self.to_kafka_record(raw)
            self.producer.produce(
                topic=self.topic,
                value=record,
                key=self.kafka_key(record),
            )

        self.producer.flush()
        self.logger.info(
            "GTFS run complete stops_produced=%d offset=%s",
            len(records),
            new_offset,
        )
        return len(records)

    # ── ETag helpers ──────────────────────────────────────────────────────────

    async def _get_cached_etag(self) -> str | None:
        raw = await self.redis.get(self._ETAG_KEY)
        return raw.decode() if raw else None

    async def _set_cached_etag(self, etag: str) -> None:
        await self.redis.set(self._ETAG_KEY, etag)
