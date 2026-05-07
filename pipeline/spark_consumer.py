"""
PySpark Structured Streaming consumer for City Intelligence Engine.

Reads from four Kafka topics, enriches each record with an H3 spatial index,
and writes micro-batches into DuckDB raw-schema tables via foreachBatch.

Run:
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \\
        pipeline/spark_consumer.py
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

import duckdb
import h3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

# ── Logging ──────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("cie.spark_consumer")

# ── Constants ─────────────────────────────────────────────────────────────────

KAFKA_BOOTSTRAP: str = "localhost:9092"
DB_PATH: str = "data/city_intelligence.duckdb"
H3_RESOLUTION: int = 8

TOPIC_311: str = "raw-311"
TOPIC_PERMITS: str = "raw-permits"
TOPIC_INSPECTIONS: str = "raw-inspections"
TOPIC_TRANSIT: str = "raw-transit"

# ── Per-topic Kafka schemas ───────────────────────────────────────────────────

SCHEMA_311: StructType = StructType(
    [
        StructField("unique_key", StringType(), True),
        StructField("created_date", StringType(), True),
        StructField("complaint_type", StringType(), True),
        StructField("descriptor", StringType(), True),
        StructField("incident_zip", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("borough", StringType(), True),
        StructField("status", StringType(), True),
        StructField("city", StringType(), True),
    ]
)

SCHEMA_PERMITS: StructType = StructType(
    [
        StructField("job_filing_number", StringType(), True),
        StructField("filing_date", StringType(), True),
        StructField("job_type", StringType(), True),
        StructField("work_type", StringType(), True),
        StructField("borough", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("estimated_job_costs", StringType(), True),
        StructField("city", StringType(), True),
    ]
)

SCHEMA_INSPECTIONS: StructType = StructType(
    [
        StructField("camis", StringType(), True),
        StructField("dba", StringType(), True),
        StructField("boro", StringType(), True),
        StructField("cuisine_description", StringType(), True),
        StructField("inspection_date", StringType(), True),
        StructField("action", StringType(), True),
        StructField("violation_code", StringType(), True),
        StructField("score", IntegerType(), True),
        StructField("grade", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("city", StringType(), True),
    ]
)

SCHEMA_TRANSIT: StructType = StructType(
    [
        StructField("stop_id", StringType(), True),
        StructField("stop_name", StringType(), True),
        StructField("stop_lat", DoubleType(), True),
        StructField("stop_lon", DoubleType(), True),
        StructField("route_ids", StringType(), True),
        StructField("city", StringType(), True),
    ]
)

# Known fields per topic — used to compute _extra
_KNOWN_FIELDS_311: frozenset[str] = frozenset(f.name for f in SCHEMA_311.fields)
_KNOWN_FIELDS_PERMITS: frozenset[str] = frozenset(f.name for f in SCHEMA_PERMITS.fields)
_KNOWN_FIELDS_INSPECTIONS: frozenset[str] = frozenset(
    f.name for f in SCHEMA_INSPECTIONS.fields
)
_KNOWN_FIELDS_TRANSIT: frozenset[str] = frozenset(f.name for f in SCHEMA_TRANSIT.fields)

# ── UDFs ─────────────────────────────────────────────────────────────────────


@F.udf(returnType=StringType())
def geo_to_h3_udf(lat: float | None, lon: float | None) -> str | None:
    """Convert a WGS-84 coordinate pair to an H3 cell index at resolution 8."""
    if lat is None or lon is None:
        return None
    try:
        if lat == 0.0 and lon == 0.0:
            return None
        return h3.geo_to_h3(lat, lon, H3_RESOLUTION)
    except Exception:
        return None


def _make_extra_udf(known_fields: frozenset[str]) -> F.udf:
    """Return a UDF that extracts unknown JSON fields into a JSON string."""
    _known = known_fields

    @F.udf(returnType=StringType())
    def extract_extra(raw_json: str | None) -> str | None:
        if raw_json is None:
            return None
        try:
            data: dict = json.loads(raw_json)
            extra = {k: v for k, v in data.items() if k not in _known}
            return json.dumps(extra) if extra else None
        except Exception:
            return None

    return extract_extra


# ── DuckDB setup ──────────────────────────────────────────────────────────────


def _setup_duckdb(db_path: str) -> None:
    """Create DuckDB schemas and raw tables if they do not already exist."""
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(db_path)
    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
        conn.execute("CREATE SCHEMA IF NOT EXISTS staging")
        conn.execute("CREATE SCHEMA IF NOT EXISTS mart")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS raw.complaints_311 (
                unique_key            VARCHAR PRIMARY KEY,
                created_date          TIMESTAMP,
                complaint_type        VARCHAR,
                descriptor            VARCHAR,
                incident_zip          VARCHAR,
                latitude              DOUBLE,
                longitude             DOUBLE,
                borough               VARCHAR,
                status                VARCHAR,
                city                  VARCHAR,
                h3_cell               VARCHAR,
                ingestion_timestamp   TIMESTAMP,
                _extra                VARCHAR
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS raw.building_permits (
                job_filing_number     VARCHAR PRIMARY KEY,
                filing_date           TIMESTAMP,
                job_type              VARCHAR,
                work_type             VARCHAR,
                borough               VARCHAR,
                latitude              DOUBLE,
                longitude             DOUBLE,
                estimated_job_costs   VARCHAR,
                city                  VARCHAR,
                h3_cell               VARCHAR,
                ingestion_timestamp   TIMESTAMP,
                _extra                VARCHAR
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS raw.restaurant_inspections (
                camis                 VARCHAR,
                dba                   VARCHAR,
                boro                  VARCHAR,
                cuisine_description   VARCHAR,
                inspection_date       TIMESTAMP,
                action                VARCHAR,
                violation_code        VARCHAR,
                score                 INTEGER,
                grade                 VARCHAR,
                latitude              DOUBLE,
                longitude             DOUBLE,
                city                  VARCHAR,
                h3_cell               VARCHAR,
                ingestion_timestamp   TIMESTAMP,
                _extra                VARCHAR
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS raw.transit_stops (
                stop_id               VARCHAR PRIMARY KEY,
                stop_name             VARCHAR,
                stop_lat              DOUBLE,
                stop_lon              DOUBLE,
                route_ids             VARCHAR,
                city                  VARCHAR,
                h3_cell               VARCHAR,
                ingestion_timestamp   TIMESTAMP,
                _extra                VARCHAR
            )
            """
        )
    finally:
        conn.close()

    logger.info("DuckDB schema and raw tables initialised at %s", db_path)


# ── DuckDB foreachBatch writers ───────────────────────────────────────────────


def _make_batch_writer(
    table: str,
    primary_key: str | None,
    db_path: str,
    topic: str,
) -> Callable[[DataFrame, int], None]:
    """
    Return a foreachBatch function that upserts a Spark micro-batch into DuckDB.

    Uses a DELETE + INSERT pattern so that re-processed records overwrite stale
    rows without requiring a UNIQUE constraint on the DuckDB table.
    """

    def write_batch(batch_df: DataFrame, epoch_id: int) -> None:
        start: float = time.perf_counter()
        try:
            pandas_df = batch_df.toPandas()
            count: int = len(pandas_df)
            if count == 0:
                logger.info(
                    "Empty batch skipped topic=%s epoch=%d", topic, epoch_id
                )
                return

            conn = duckdb.connect(db_path)
            try:
                if primary_key and primary_key in pandas_df.columns:
                    keys = pandas_df[primary_key].dropna().tolist()
                    if keys:
                        placeholders = ", ".join(["?" for _ in keys])
                        conn.execute(
                            f"DELETE FROM {table} WHERE {primary_key} IN ({placeholders})",
                            keys,
                        )
                conn.execute(f"INSERT INTO {table} SELECT * FROM pandas_df")
            finally:
                conn.close()

            duration: float = round(time.perf_counter() - start, 3)
            logger.info(
                "Batch written topic=%s table=%s epoch=%d records=%d duration_s=%s",
                topic,
                table,
                epoch_id,
                count,
                duration,
            )

        except Exception as exc:
            logger.error(
                "Batch write failed topic=%s table=%s epoch=%d error=%s",
                topic,
                table,
                epoch_id,
                exc,
                exc_info=True,
            )
            raise

    return write_batch


# ── Stream builders ───────────────────────────────────────────────────────────


def _read_kafka(spark: SparkSession, topic: str) -> DataFrame:
    """Return a raw Kafka streaming DataFrame for *topic*."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def build_311_stream(spark: SparkSession, db_path: str) -> object:
    """Build and return the 311-complaints streaming query."""
    extra_udf = _make_extra_udf(_KNOWN_FIELDS_311)

    raw = _read_kafka(spark, TOPIC_311)
    parsed = (
        raw.select(
            F.col("value").cast("string").alias("_raw"),
            F.from_json(F.col("value").cast("string"), SCHEMA_311).alias("d"),
        )
        .select(
            "d.*",
            extra_udf(F.col("_raw")).alias("_extra"),
        )
        .withColumn("h3_cell", geo_to_h3_udf(F.col("latitude"), F.col("longitude")))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("created_date", F.to_timestamp("created_date"))
        .withWatermark("created_date", "2 hours")
    )

    return (
        parsed.writeStream.foreachBatch(
            _make_batch_writer(
                table="raw.complaints_311",
                primary_key="unique_key",
                db_path=db_path,
                topic=TOPIC_311,
            )
        )
        .outputMode("append")
        .option("checkpointLocation", f"data/checkpoints/{TOPIC_311}")
        .start()
    )


def build_permits_stream(spark: SparkSession, db_path: str) -> object:
    """Build and return the building-permits streaming query."""
    extra_udf = _make_extra_udf(_KNOWN_FIELDS_PERMITS)

    raw = _read_kafka(spark, TOPIC_PERMITS)
    parsed = (
        raw.select(
            F.col("value").cast("string").alias("_raw"),
            F.from_json(F.col("value").cast("string"), SCHEMA_PERMITS).alias("d"),
        )
        .select(
            "d.*",
            extra_udf(F.col("_raw")).alias("_extra"),
        )
        .withColumn("h3_cell", geo_to_h3_udf(F.col("latitude"), F.col("longitude")))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("filing_date", F.to_timestamp("filing_date"))
        .withWatermark("filing_date", "2 hours")
    )

    return (
        parsed.writeStream.foreachBatch(
            _make_batch_writer(
                table="raw.building_permits",
                primary_key="job_filing_number",
                db_path=db_path,
                topic=TOPIC_PERMITS,
            )
        )
        .outputMode("append")
        .option("checkpointLocation", f"data/checkpoints/{TOPIC_PERMITS}")
        .start()
    )


def build_inspections_stream(spark: SparkSession, db_path: str) -> object:
    """Build and return the restaurant-inspections streaming query."""
    extra_udf = _make_extra_udf(_KNOWN_FIELDS_INSPECTIONS)

    raw = _read_kafka(spark, TOPIC_INSPECTIONS)
    parsed = (
        raw.select(
            F.col("value").cast("string").alias("_raw"),
            F.from_json(F.col("value").cast("string"), SCHEMA_INSPECTIONS).alias("d"),
        )
        .select(
            "d.*",
            extra_udf(F.col("_raw")).alias("_extra"),
        )
        .withColumn("h3_cell", geo_to_h3_udf(F.col("latitude"), F.col("longitude")))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("inspection_date", F.to_timestamp("inspection_date"))
        .withWatermark("inspection_date", "2 hours")
    )

    return (
        parsed.writeStream.foreachBatch(
            _make_batch_writer(
                table="raw.restaurant_inspections",
                primary_key=None,  # No single natural key; camis + date is composite
                db_path=db_path,
                topic=TOPIC_INSPECTIONS,
            )
        )
        .outputMode("append")
        .option("checkpointLocation", f"data/checkpoints/{TOPIC_INSPECTIONS}")
        .start()
    )


def build_transit_stream(spark: SparkSession, db_path: str) -> object:
    """Build and return the transit-stops streaming query."""
    extra_udf = _make_extra_udf(_KNOWN_FIELDS_TRANSIT)

    raw = _read_kafka(spark, TOPIC_TRANSIT)
    parsed = (
        raw.select(
            F.col("value").cast("string").alias("_raw"),
            F.from_json(F.col("value").cast("string"), SCHEMA_TRANSIT).alias("d"),
        )
        .select(
            "d.*",
            extra_udf(F.col("_raw")).alias("_extra"),
        )
        # Transit uses stop_lat / stop_lon, not latitude / longitude
        .withColumn("h3_cell", geo_to_h3_udf(F.col("stop_lat"), F.col("stop_lon")))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        # Watermark on ingestion_timestamp since stop records carry no event date
        .withWatermark("ingestion_timestamp", "2 hours")
    )

    return (
        parsed.writeStream.foreachBatch(
            _make_batch_writer(
                table="raw.transit_stops",
                primary_key="stop_id",
                db_path=db_path,
                topic=TOPIC_TRANSIT,
            )
        )
        .outputMode("append")
        .option("checkpointLocation", f"data/checkpoints/{TOPIC_TRANSIT}")
        .start()
    )


# ── SparkSession factory ───────────────────────────────────────────────────────


def create_spark_session() -> SparkSession:
    """Create and return a SparkSession configured for Kafka + local DuckDB."""
    return (
        SparkSession.builder.appName("CIE-StructuredStreaming")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        )
        .config("spark.sql.streaming.checkpointLocation", "data/checkpoints")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )


# ── Entry point ───────────────────────────────────────────────────────────────


def main() -> None:
    """Initialise DuckDB, start all four Kafka streams, and block until any terminates."""
    _setup_duckdb(DB_PATH)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    logger.info("Starting all streaming queries …")

    queries = [
        build_311_stream(spark, DB_PATH),
        build_permits_stream(spark, DB_PATH),
        build_inspections_stream(spark, DB_PATH),
        build_transit_stream(spark, DB_PATH),
    ]

    logger.info(
        "All %d streaming queries active. Awaiting termination …", len(queries)
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
