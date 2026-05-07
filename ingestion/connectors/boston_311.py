"""
Boston 311 Service Requests connector.

Source  : City of Boston Open Data — 311 Service Requests
Endpoint: https://data.boston.gov/resource/wc8w-nujj.json
Topic   : raw-311  (unified with NYC 311 topic)
Offset  : last seen ``open_dt`` (ISO-8601 stored in Redis)

Boston fields are mapped to the shared 311 schema so the Spark consumer
and dbt staging models can process both cities uniformly.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, field_validator

from ingestion.connectors import SocrataConnector


class Boston311Record(BaseModel):
    """Pydantic schema for a single Boston 311 record from the Socrata API."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    case_enquiry_id: str | None = None
    open_dt: str | None = None
    subject: str | None = None
    reason: str | None = None
    type: str | None = None
    case_status: str | None = None
    closure_reason: str | None = None
    neighborhood: str | None = None
    neighborhood_services_district: str | None = None
    ward: str | None = None
    precinct: str | None = None
    location_street_name: str | None = None
    location_zipcode: str | None = None
    latitude: str | None = None
    longitude: str | None = None
    source: str | None = None

    @field_validator("case_enquiry_id", mode="before")
    @classmethod
    def coerce_id(cls, v: Any) -> str | None:
        return str(v) if v is not None else None

    @field_validator("latitude", "longitude", mode="before")
    @classmethod
    def coerce_coordinate(cls, v: Any) -> str | None:
        return str(v) if v is not None else None


class Boston311Connector(SocrataConnector):
    """
    Incremental connector for Boston 311 service requests.

    Maps Boston-specific fields to the shared CIE 311 schema:
        case_enquiry_id  → unique_key
        open_dt          → created_date
        subject / reason → complaint_type
        case_status      → status
        neighborhood     → borough  (nearest Boston equivalent)
        location_zipcode → incident_zip
    """

    topic: str = "raw-311"
    redis_offset_key: str = "offset:boston_311"

    # Boston uses the City of Boston CKAN/Socrata portal
    endpoint: str = "https://data.boston.gov/resource/wc8w-nujj.json"
    date_field: str = "open_dt"

    def _socrata_headers(self) -> dict[str, str]:
        """Boston's Socrata portal does not use the NYC app token."""
        return {"Accept": "application/json"}

    def to_kafka_record(self, raw: dict[str, Any]) -> dict[str, Any]:
        """
        Validate *raw* against :class:`Boston311Record` and map to the
        unified 311 Kafka schema.
        """
        record = Boston311Record.model_validate(raw)

        known_keys = set(Boston311Record.model_fields.keys())
        extra = {k: v for k, v in raw.items() if k not in known_keys}

        # Derive a human-readable complaint type from Boston's hierarchical fields
        complaint_type = (
            record.type
            or record.reason
            or record.subject
            or "Unknown"
        )

        return {
            "unique_key": record.case_enquiry_id,
            "created_date": record.open_dt,
            "complaint_type": complaint_type,
            "descriptor": record.reason,
            "incident_zip": record.location_zipcode,
            "latitude": record.latitude,
            "longitude": record.longitude,
            "borough": record.neighborhood,
            "status": record.case_status,
            "city": "Boston",
            "_extra": extra or None,
            "_source": "boston_opendata_311",
        }

    def kafka_key(self, record: dict[str, Any]) -> str | None:
        return record.get("unique_key")
