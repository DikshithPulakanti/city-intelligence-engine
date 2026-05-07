-- =============================================================================
--  City Intelligence Engine — Database Initialisation
--  Runs automatically on first container start via docker-entrypoint-initdb.d
-- =============================================================================

-- ── Extensions ───────────────────────────────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS postgis_topology;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE EXTENSION IF NOT EXISTS pg_trgm;       -- fuzzy text search

-- ── Schemas ──────────────────────────────────────────────────────────────────
-- raw    : landing zone, mirrors source APIs 1-to-1
-- staging: cleaned, deduplicated, type-cast data
-- mart   : aggregated, model-ready feature tables and served views

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS mart;

-- MLflow stores its metadata in the public schema; grant access
GRANT ALL PRIVILEGES ON SCHEMA public   TO current_user;
GRANT ALL PRIVILEGES ON SCHEMA raw      TO current_user;
GRANT ALL PRIVILEGES ON SCHEMA staging  TO current_user;
GRANT ALL PRIVILEGES ON SCHEMA mart     TO current_user;

-- ── Raw Schema Tables ────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS raw.complaints_311 (
    id                  BIGSERIAL PRIMARY KEY,
    unique_key          TEXT,
    created_date        TIMESTAMPTZ,
    closed_date         TIMESTAMPTZ,
    agency              TEXT,
    agency_name         TEXT,
    complaint_type      TEXT,
    descriptor          TEXT,
    location_type       TEXT,
    incident_zip        TEXT,
    city                TEXT,
    borough             TEXT,
    latitude            DOUBLE PRECISION,
    longitude           DOUBLE PRECISION,
    geom                GEOMETRY(Point, 4326),
    status              TEXT,
    raw_payload         JSONB,
    ingested_at         TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.building_permits (
    id                  BIGSERIAL PRIMARY KEY,
    job_filing_number   TEXT,
    house_number        TEXT,
    street_name         TEXT,
    borough             TEXT,
    block               TEXT,
    lot                 TEXT,
    community_board     TEXT,
    zip_code            TEXT,
    job_type            TEXT,
    job_status          TEXT,
    filing_date         DATE,
    issuance_date       DATE,
    expiration_date     DATE,
    owner_first_name    TEXT,
    owner_last_name      TEXT,
    latitude            DOUBLE PRECISION,
    longitude           DOUBLE PRECISION,
    geom                GEOMETRY(Point, 4326),
    raw_payload         JSONB,
    ingested_at         TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.restaurant_inspections (
    id                  BIGSERIAL PRIMARY KEY,
    camis               TEXT,
    dba                 TEXT,
    boro                TEXT,
    building            TEXT,
    street              TEXT,
    zipcode             TEXT,
    phone               TEXT,
    cuisine_description TEXT,
    inspection_date     DATE,
    action              TEXT,
    violation_code      TEXT,
    violation_description TEXT,
    critical_flag       TEXT,
    score               INTEGER,
    grade               TEXT,
    grade_date          DATE,
    latitude            DOUBLE PRECISION,
    longitude           DOUBLE PRECISION,
    geom                GEOMETRY(Point, 4326),
    raw_payload         JSONB,
    ingested_at         TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.transit_turnstile (
    id                  BIGSERIAL PRIMARY KEY,
    ca                  TEXT,
    unit                TEXT,
    scp                 TEXT,
    station             TEXT,
    linename            TEXT,
    division            TEXT,
    date_time           TIMESTAMPTZ,
    desc_field          TEXT,
    entries             BIGINT,
    exits               BIGINT,
    raw_payload         JSONB,
    ingested_at         TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.yelp_businesses (
    id                  BIGSERIAL PRIMARY KEY,
    yelp_id             TEXT UNIQUE,
    name                TEXT,
    alias               TEXT,
    categories          JSONB,
    rating              NUMERIC(3,1),
    review_count        INTEGER,
    price               TEXT,
    phone               TEXT,
    address             JSONB,
    latitude            DOUBLE PRECISION,
    longitude           DOUBLE PRECISION,
    geom                GEOMETRY(Point, 4326),
    is_closed           BOOLEAN,
    raw_payload         JSONB,
    ingested_at         TIMESTAMPTZ DEFAULT NOW(),
    updated_at          TIMESTAMPTZ DEFAULT NOW()
);

-- ── Staging Schema Tables ────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS staging.events (
    id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    source              TEXT NOT NULL,         -- '311', 'permits', 'inspections', 'transit', 'yelp'
    event_type          TEXT NOT NULL,
    event_timestamp     TIMESTAMPTZ NOT NULL,
    borough             TEXT,
    zip_code            TEXT,
    latitude            DOUBLE PRECISION,
    longitude           DOUBLE PRECISION,
    geom                GEOMETRY(Point, 4326),
    attributes          JSONB,
    source_id           TEXT,
    processed_at        TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.neighborhoods (
    id                  SERIAL PRIMARY KEY,
    nta_code            TEXT UNIQUE NOT NULL,   -- NYC Neighborhood Tabulation Area
    nta_name            TEXT NOT NULL,
    borough             TEXT NOT NULL,
    geom                GEOMETRY(MultiPolygon, 4326),
    created_at          TIMESTAMPTZ DEFAULT NOW()
);

-- ── Mart Schema Tables ───────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS mart.neighborhood_features (
    id                      UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    nta_code                TEXT NOT NULL,
    feature_date            DATE NOT NULL,
    complaints_count        INTEGER,
    permits_count           INTEGER,
    inspection_score_avg    NUMERIC(5,2),
    transit_entries_sum     BIGINT,
    yelp_rating_avg         NUMERIC(3,2),
    yelp_business_count     INTEGER,
    vitality_score          NUMERIC(5,4),
    computed_at             TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (nta_code, feature_date)
);

CREATE TABLE IF NOT EXISTS mart.predictions (
    id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    nta_code            TEXT NOT NULL,
    prediction_date     DATE NOT NULL,
    horizon_days        INTEGER NOT NULL,
    model_name          TEXT NOT NULL,
    model_version       TEXT,
    target              TEXT NOT NULL,         -- 'vitality_score', 'churn_prob', etc.
    predicted_value     NUMERIC(10,6),
    confidence_lower    NUMERIC(10,6),
    confidence_upper    NUMERIC(10,6),
    feature_snapshot    JSONB,
    created_at          TIMESTAMPTZ DEFAULT NOW()
);

-- ── Spatial Indexes ──────────────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_complaints_311_geom      ON raw.complaints_311      USING GIST (geom);
CREATE INDEX IF NOT EXISTS idx_building_permits_geom    ON raw.building_permits    USING GIST (geom);
CREATE INDEX IF NOT EXISTS idx_inspections_geom         ON raw.restaurant_inspections USING GIST (geom);
CREATE INDEX IF NOT EXISTS idx_yelp_businesses_geom     ON raw.yelp_businesses     USING GIST (geom);
CREATE INDEX IF NOT EXISTS idx_staging_events_geom      ON staging.events          USING GIST (geom);
CREATE INDEX IF NOT EXISTS idx_neighborhoods_geom       ON staging.neighborhoods   USING GIST (geom);

-- ── General Indexes ──────────────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_complaints_ingested_at   ON raw.complaints_311      (ingested_at DESC);
CREATE INDEX IF NOT EXISTS idx_complaints_borough       ON raw.complaints_311      (borough);
CREATE INDEX IF NOT EXISTS idx_complaints_type          ON raw.complaints_311      (complaint_type);
CREATE INDEX IF NOT EXISTS idx_staging_events_ts        ON staging.events          (event_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_staging_events_source    ON staging.events          (source);
CREATE INDEX IF NOT EXISTS idx_mart_nf_nta_date         ON mart.neighborhood_features (nta_code, feature_date DESC);
CREATE INDEX IF NOT EXISTS idx_mart_pred_nta_date       ON mart.predictions         (nta_code, prediction_date DESC);

-- ── Completion notice ────────────────────────────────────────────────────────
DO $$
BEGIN
    RAISE NOTICE 'City Intelligence Engine DB initialised: schemas raw, staging, mart; PostGIS enabled.';
END
$$;
