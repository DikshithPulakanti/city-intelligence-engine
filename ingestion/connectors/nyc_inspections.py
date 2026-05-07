"""
NYC Restaurant Inspections connector.

Source  : NYC Open Data — DOHMH Restaurant Inspection Results
Endpoint: https://data.cityofnewyork.us/resource/43nn-pn8j.json
Topic   : raw-inspections
Offset  : last seen ``inspection_date`` (ISO-8601 stored in Redis)
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, field_validator

from ingestion.connectors import SocrataConnector


class NYCInspectionRecord(BaseModel):
    """Pydantic schema for a single DOHMH inspection record from the Socrata API."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    camis: str | None = None
    dba: str | None = None
    boro: str | None = None
    cuisine_description: str | None = None
    inspection_date: str | None = None
    action: str | None = None
    violation_code: str | None = None
    score: str | None = None
    grade: str | None = None
    latitude: str | None = None
    longitude: str | None = None
    city: str | None = None

    @field_validator("camis", mode="before")
    @classmethod
    def coerce_camis(cls, v: Any) -> str | None:
        return str(v) if v is not None else None

    @field_validator("score", mode="before")
    @classmethod
    def coerce_score(cls, v: Any) -> str | None:
        """Score arrives as numeric or empty string from the API."""
        if v is None or str(v).strip() == "":
            return None
        return str(v)

    @field_validator("latitude", "longitude", mode="before")
    @classmethod
    def coerce_coordinate(cls, v: Any) -> str | None:
        return str(v) if v is not None else None


class NYCInspectionsConnector(SocrataConnector):
    """Incremental connector for NYC DOHMH restaurant inspections."""

    topic: str = "raw-inspections"
    redis_offset_key: str = "offset:nyc_inspections"

    endpoint: str = "https://data.cityofnewyork.us/resource/43nn-pn8j.json"
    date_field: str = "inspection_date"

    def to_kafka_record(self, raw: dict[str, Any]) -> dict[str, Any]:
        """
        Validate *raw* against :class:`NYCInspectionRecord` and return a clean dict.
        """
        record = NYCInspectionRecord.model_validate(raw)

        known_keys = set(NYCInspectionRecord.model_fields.keys())
        extra = {k: v for k, v in raw.items() if k not in known_keys}

        return {
            "camis": record.camis,
            "dba": record.dba,
            "boro": record.boro,
            "cuisine_description": record.cuisine_description,
            "inspection_date": record.inspection_date,
            "action": record.action,
            "violation_code": record.violation_code,
            "score": record.score,
            "grade": record.grade,
            "latitude": record.latitude,
            "longitude": record.longitude,
            "city": record.city or "New York",
            "_extra": extra or None,
            "_source": "nyc_dohmh_inspections",
        }

    def kafka_key(self, record: dict[str, Any]) -> str | None:
        # camis + inspection_date gives a logical composite key
        camis = record.get("camis") or ""
        date = record.get("inspection_date") or ""
        key = f"{camis}_{date}"
        return key if key != "_" else None
