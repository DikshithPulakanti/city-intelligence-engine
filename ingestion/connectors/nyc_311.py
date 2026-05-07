"""
NYC 311 Service Requests connector.

Source  : NYC Open Data — 311 Service Requests from 2010 to Present
Endpoint: https://data.cityofnewyork.us/resource/ars2-jnap.json
Topic   : raw-311
Offset  : last seen ``created_date`` (ISO-8601 stored in Redis)
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, field_validator

from ingestion.connectors import SocrataConnector


class NYC311Record(BaseModel):
    """Pydantic schema for a single 311 complaint from the Socrata API."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    unique_key: str | None = None
    created_date: str | None = None
    complaint_type: str | None = None
    descriptor: str | None = None
    incident_zip: str | None = None
    latitude: str | None = None
    longitude: str | None = None
    borough: str | None = None
    status: str | None = None
    city: str | None = None

    @field_validator("unique_key", mode="before")
    @classmethod
    def coerce_unique_key(cls, v: Any) -> str | None:
        return str(v) if v is not None else None

    @field_validator("latitude", "longitude", mode="before")
    @classmethod
    def coerce_coordinate(cls, v: Any) -> str | None:
        """Accept both string and numeric coordinates from the API."""
        return str(v) if v is not None else None


class NYC311Connector(SocrataConnector):
    """Incremental connector for NYC 311 complaints."""

    topic: str = "raw-311"
    redis_offset_key: str = "offset:nyc_311"

    endpoint: str = "https://data.cityofnewyork.us/resource/ars2-jnap.json"
    date_field: str = "created_date"

    def to_kafka_record(self, raw: dict[str, Any]) -> dict[str, Any]:
        """
        Validate *raw* against :class:`NYC311Record` and return a clean dict.

        Unknown fields are preserved in an ``_extra`` mapping so the Spark
        consumer's ``_extra`` column captures them.
        """
        record = NYC311Record.model_validate(raw)

        known_keys = set(NYC311Record.model_fields.keys())
        extra = {k: v for k, v in raw.items() if k not in known_keys}

        return {
            "unique_key": record.unique_key,
            "created_date": record.created_date,
            "complaint_type": record.complaint_type,
            "descriptor": record.descriptor,
            "incident_zip": record.incident_zip,
            "latitude": record.latitude,
            "longitude": record.longitude,
            "borough": record.borough,
            "status": record.status,
            "city": record.city or "New York",
            "_extra": extra or None,
            "_source": "nyc_opendata_311",
        }

    def kafka_key(self, record: dict[str, Any]) -> str | None:
        return record.get("unique_key")
