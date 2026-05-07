"""
Ingestion orchestrator for City Intelligence Engine.

Runs all connectors concurrently via ``asyncio.gather``, optionally on a
repeating schedule.  Designed to be run as a standalone process:

    python -m ingestion.orchestrator
    python -m ingestion.orchestrator --once
    python -m ingestion.orchestrator --interval 600
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from typing import Any

import httpx
import redis.asyncio as aioredis

from ingestion.config import Settings
from ingestion.config import settings as default_settings
from ingestion.connectors.boston_311 import Boston311Connector
from ingestion.connectors.nyc_311 import NYC311Connector
from ingestion.connectors.nyc_inspections import NYCInspectionsConnector
from ingestion.connectors.nyc_permits import NYCPermitsConnector
from ingestion.connectors.transit_gtfs import TransitGTFSConnector
from ingestion.kafka_producer import CIEKafkaProducer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("cie.ingestion.orchestrator")


# ── Single-pass run ───────────────────────────────────────────────────────────


async def run_all_once(cfg: Settings) -> dict[str, int | str]:
    """
    Instantiate every connector, run them concurrently, and return a
    per-connector summary dict.

    Returns
    -------
    dict
        Keys are connector class names; values are either the integer record
        count produced or an error string if the connector raised.
    """
    async with httpx.AsyncClient(
        timeout=httpx.Timeout(cfg.http_timeout_s),
        follow_redirects=True,
    ) as http:
        redis_client: aioredis.Redis = aioredis.from_url(
            cfg.redis_url, decode_responses=False
        )
        producer = CIEKafkaProducer(cfg.kafka_bootstrap_servers)

        try:
            connectors = [
                NYC311Connector(http, redis_client, producer, cfg),
                NYCPermitsConnector(http, redis_client, producer, cfg),
                NYCInspectionsConnector(http, redis_client, producer, cfg),
                Boston311Connector(http, redis_client, producer, cfg),
                TransitGTFSConnector(http, redis_client, producer, cfg),
            ]

            results: list[Any] = await asyncio.gather(
                *[c.run_once() for c in connectors],
                return_exceptions=True,
            )

            summary: dict[str, int | str] = {}
            for connector, result in zip(connectors, results):
                name = connector.__class__.__name__
                if isinstance(result, BaseException):
                    logger.error(
                        "Connector failed connector=%s error=%s",
                        name,
                        result,
                        exc_info=result,
                    )
                    summary[name] = f"ERROR: {result}"
                else:
                    summary[name] = result

            return summary

        finally:
            await redis_client.aclose()
            producer.close()


# ── Scheduled loop ────────────────────────────────────────────────────────────


async def run_loop(cfg: Settings) -> None:
    """
    Run all connectors on a repeating schedule until interrupted.

    Each iteration waits *cfg.run_interval_s* seconds between the end of
    one pass and the start of the next.  A ``SIGINT`` / ``SIGTERM`` triggers
    a graceful shutdown after the current pass completes.
    """
    _shutdown = asyncio.Event()

    def _handle_signal(sig: signal.Signals) -> None:
        logger.info("Signal %s received — shutting down after current pass", sig.name)
        _shutdown.set()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal, sig)

    iteration = 0
    while not _shutdown.is_set():
        iteration += 1
        logger.info("Ingestion pass #%d starting …", iteration)

        summary = await run_all_once(cfg)
        total = sum(v for v in summary.values() if isinstance(v, int))

        logger.info(
            "Pass #%d complete total_records=%d summary=%s",
            iteration,
            total,
            summary,
        )

        if _shutdown.is_set():
            break

        logger.info(
            "Sleeping %.0fs before next pass (Ctrl-C to exit) …",
            cfg.run_interval_s,
        )
        try:
            await asyncio.wait_for(
                asyncio.shield(_shutdown.wait()),
                timeout=cfg.run_interval_s,
            )
        except TimeoutError:
            pass  # normal — sleep elapsed, time for the next pass


# ── CLI entry point ───────────────────────────────────────────────────────────


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="City Intelligence Engine — ingestion orchestrator"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run all connectors exactly once and exit.",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=None,
        metavar="SECONDS",
        help="Override the run interval (default: INGESTION_INTERVAL_S env var or 300s).",
    )
    return parser.parse_args()


def main() -> None:
    """CLI entry point for ``python -m ingestion.orchestrator``."""
    args = _parse_args()
    cfg = default_settings

    if args.interval is not None:
        cfg.run_interval_s = args.interval

    if args.once:
        summary = asyncio.run(run_all_once(cfg))
        total = sum(v for v in summary.values() if isinstance(v, int))
        errors = [k for k, v in summary.items() if isinstance(v, str)]

        logger.info("Run complete total_records=%d summary=%s", total, summary)
        if errors:
            logger.error("Connectors with errors: %s", errors)
            sys.exit(1)
    else:
        asyncio.run(run_loop(cfg))


if __name__ == "__main__":
    main()
