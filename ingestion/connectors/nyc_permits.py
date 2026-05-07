"""
NYC Building Permits connector.

Source  : NYC Open Data — DOB Job Application Filings
Endpoint: https://data.cityofnewyork.us/resource/ic3t-wcy2.json
Topic   : raw-permits
Offset  : last seen ``filing_date`` (ISO-8601 stored in Redis)
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, field_validator

from ingestion.connectors import SocrataConnector


class NYCPermitRecord(BaseModel):
    """Pydantic schema for a single DOB permit record from the Socrata API."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    job_filing_number: str | None = None
    filing_date: str | None = None
    job_type: str | None = None
    work_type: str | None = None
    borough: str | None = None
    latitude: str | None = None
    longitude: str | None = None
    estimated_job_costs: str | None = None
    city: str | None = None

    @field_validator("job_filing_number", mode="before")
    @classmethod
    def coerce_filing_number(cls, v: Any) -> str | None:
        return str(v) if v is not None else None

    @field_validator("latitude", "longitude", mode="before")
    @classmethod
    def coerce_coordinate(cls, v: Any) -> str | None:
        return str(v) if v is not None else None

    @field_validator("estimated_job_costs", mode="before")
    @classmethod
    def coerce_cost(cls, v: Any) -> str | None:
        return str(v) if v is not None else None


class NYCPermitsConnector(SocrataConnector):
    """Incremental connector for NYC DOB building permit filings."""

    topic: str = "raw-permits"
    redis_offset_key: str = "offset:nyc_permits"

    endpoint: str = "https://data.cityofnewyork.us/resource/ic3t-wcy2.json"
    date_field: str = "filing_date"

    def to_kafka_record(self, raw: dict[str, Any]) -> dict[str, Any]:
        """
        Validate *raw* against :class:`NYCPermitRecord` and return a clean dict.
        """
        record = NYCPermitRecord.model_validate(raw)

        known_keys = set(NYCPermitRecord.model_fields.keys())
        extra = {k: v for k, v in raw.items() if k not in known_keys}

        return {
            "job_filing_number": record.job_filing_number,
            "filing_date": record.filing_date,
            "job_type": record.job_type,
            "work_type": record.work_type,
            "borough": record.borough,
            "latitude": record.latitude,
            "longitude": record.longitude,
            "estimated_job_costs": record.estimated_job_costs,
            "city": record.city or "New York",
            "_extra": extra or None,
            "_source": "nyc_opendata_permits",
        }

    def kafka_key(self, record: dict[str, Any]) -> str | None:
        return record.get("job_filing_number")
