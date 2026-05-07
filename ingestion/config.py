"""
Centralised configuration for the ingestion package.

All values can be overridden via environment variables or a .env file.
Load order: defaults → .env file → environment variables.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _env(key: str, default: str = "") -> str:
    """Read *key* from the environment, falling back to *default*."""
    return os.getenv(key, default)


def _load_dotenv(path: str = ".env") -> None:
    """Minimal .env loader (avoids requiring python-dotenv as a hard dep)."""
    env_file = Path(path)
    if not env_file.exists():
        return
    for line in env_file.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        os.environ.setdefault(key, val)


# Load .env once at import time (no-op if already set by the shell)
_load_dotenv()


@dataclass
class Settings:
    """Runtime configuration for all ingestion components."""

    # ── Kafka ─────────────────────────────────────────────────────────────────
    kafka_bootstrap_servers: str = field(
        default_factory=lambda: _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )

    # ── Redis ─────────────────────────────────────────────────────────────────
    redis_url: str = field(
        default_factory=lambda: _env("REDIS_URL", "redis://localhost:6380")
    )

    # ── API credentials ───────────────────────────────────────────────────────
    nyc_opendata_app_token: str = field(
        default_factory=lambda: _env("NYC_OPENDATA_APP_TOKEN", "")
    )
    yelp_api_key: str = field(
        default_factory=lambda: _env("YELP_API_KEY", "")
    )

    # ── GTFS ──────────────────────────────────────────────────────────────────
    gtfs_url: str = field(
        default_factory=lambda: _env(
            "GTFS_URL",
            "http://web.mta.info/developers/data/nyct/subway/google_transit.zip",
        )
    )

    # ── Kafka topics ──────────────────────────────────────────────────────────
    topic_311: str = "raw-311"
    topic_permits: str = "raw-permits"
    topic_inspections: str = "raw-inspections"
    topic_transit: str = "raw-transit"

    # ── Redis offset keys ─────────────────────────────────────────────────────
    offset_nyc_311: str = "offset:nyc_311"
    offset_nyc_permits: str = "offset:nyc_permits"
    offset_nyc_inspections: str = "offset:nyc_inspections"
    offset_boston_311: str = "offset:boston_311"
    offset_transit_gtfs: str = "offset:transit_gtfs"

    # ── HTTP / retry behaviour ────────────────────────────────────────────────
    batch_size: int = 1_000
    http_timeout_s: float = 30.0
    max_retries: int = 3
    retry_base_delay_s: float = 1.0

    # ── Orchestrator ──────────────────────────────────────────────────────────
    run_interval_s: float = field(
        default_factory=lambda: float(_env("INGESTION_INTERVAL_S", "300"))
    )


# Module-level singleton — import as `from ingestion.config import settings`
settings: Settings = Settings()
