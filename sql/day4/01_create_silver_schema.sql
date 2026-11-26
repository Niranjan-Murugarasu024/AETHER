BEGIN;

CREATE SCHEMA silver;
CREATE SCHEMA ops;

-- ============================================================
-- SILVER: NYC TLC Yellow Taxi
-- No invented trip-level primary key.
-- Duplicate source records are preserved.
-- ============================================================

CREATE TABLE silver.tlc_yellow_trips (
    "VendorID" INTEGER,
    tpep_pickup_datetime TIMESTAMP(6) WITHOUT TIME ZONE,
    tpep_dropoff_datetime TIMESTAMP(6) WITHOUT TIME ZONE,
    passenger_count INTEGER,
    trip_distance NUMERIC(12, 2),
    "RatecodeID" INTEGER,
    store_and_fwd_flag TEXT,
    "PULocationID" INTEGER,
    "DOLocationID" INTEGER,
    payment_type INTEGER,
    fare_amount NUMERIC(12, 2),
    extra NUMERIC(12, 2),
    mta_tax NUMERIC(12, 2),
    tip_amount NUMERIC(12, 2),
    tolls_amount NUMERIC(12, 2),
    improvement_surcharge NUMERIC(12, 2),
    total_amount NUMERIC(12, 2),
    congestion_surcharge NUMERIC(12, 2),
    "Airport_fee" NUMERIC(12, 2),
    pickup_borough TEXT,
    pickup_zone TEXT,
    pickup_service_zone TEXT,
    dropoff_borough TEXT,
    dropoff_zone TEXT,
    dropoff_service_zone TEXT,
    source_object_key TEXT NOT NULL,
    quality_warning_reasons TEXT NOT NULL,
    quality_warning_count INTEGER NOT NULL,
    source_month VARCHAR(7) NOT NULL
        CHECK (source_month ~ '^[0-9]{4}-(0[1-9]|1[0-2])$')
);

CREATE INDEX idx_tlc_yellow_trips_source_object
    ON silver.tlc_yellow_trips (source_object_key);

CREATE INDEX idx_tlc_yellow_trips_source_month
    ON silver.tlc_yellow_trips (source_month);

-- ============================================================
-- OPS: Load execution history
-- Lifecycle: STAGED -> SUCCEEDED
-- Failed attempts are recorded separately after rollback.
-- ============================================================

CREATE TABLE ops.pipeline_loads (
    run_id TEXT PRIMARY KEY
        CHECK (btrim(run_id) <> ''),
    source_object_key TEXT NOT NULL
        CHECK (btrim(source_object_key) <> ''),
    source_sha256 TEXT NOT NULL
        CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    source_month VARCHAR(7) NOT NULL
        CHECK (source_month ~ '^[0-9]{4}-(0[1-9]|1[0-2])$'),
    expected_rows BIGINT NOT NULL
        CHECK (expected_rows >= 0),
    loaded_rows BIGINT NOT NULL DEFAULT 0
        CHECK (loaded_rows >= 0 AND loaded_rows <= expected_rows),
    status TEXT NOT NULL
        CHECK (status IN ('STAGED', 'SUCCEEDED', 'FAILED')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    completed_at TIMESTAMPTZ,
    error_message TEXT,

    CONSTRAINT uq_pipeline_load_source_run
        UNIQUE (source_object_key, run_id),

    CONSTRAINT ck_pipeline_load_completion
        CHECK (
            (status = 'STAGED' AND completed_at IS NULL)
            OR
            (status IN ('SUCCEEDED', 'FAILED') AND completed_at IS NOT NULL)
        ),

    CONSTRAINT ck_pipeline_load_success_count
        CHECK (
            status <> 'SUCCEEDED'
            OR loaded_rows = expected_rows
        )
);

CREATE INDEX idx_pipeline_loads_source_started
    ON ops.pipeline_loads (source_object_key, started_at DESC);

-- ============================================================
-- OPS: Currently published version of each source object
-- ============================================================

CREATE TABLE ops.source_load_state (
    source_object_key TEXT PRIMARY KEY,
    active_run_id TEXT NOT NULL,
    source_sha256 TEXT NOT NULL
        CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    source_month VARCHAR(7) NOT NULL
        CHECK (source_month ~ '^[0-9]{4}-(0[1-9]|1[0-2])$'),
    row_count BIGINT NOT NULL CHECK (row_count >= 0),
    published_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),

    CONSTRAINT fk_source_state_active_run
        FOREIGN KEY (source_object_key, active_run_id)
        REFERENCES ops.pipeline_loads (source_object_key, run_id)
);

COMMIT;
