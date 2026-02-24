-- Cascade Data Pipeline — Retail Data Warehouse Schema
-- Designed for analytical workloads: star schema with a central fact table
-- and supporting dimension tables.

-- ─────────────────────────────────────────────────────────────
-- Dimension: Time
-- Pre-populated via pipeline; avoids per-query date arithmetic.
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dim_time (
    time_id     SERIAL PRIMARY KEY,
    date        DATE        NOT NULL,
    year        INTEGER     NOT NULL,
    quarter     INTEGER     NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month       INTEGER     NOT NULL CHECK (month BETWEEN 1 AND 12),
    week        INTEGER     NOT NULL CHECK (week BETWEEN 1 AND 53),
    day_of_week INTEGER     NOT NULL CHECK (day_of_week BETWEEN 0 AND 6),
    is_weekend  BOOLEAN     NOT NULL,
    is_holiday  BOOLEAN     NOT NULL DEFAULT FALSE,
    CONSTRAINT uq_dim_time_date UNIQUE (date)
);

-- ─────────────────────────────────────────────────────────────
-- Dimension: Customer
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_id  VARCHAR(50)  PRIMARY KEY,
    segment      VARCHAR(50)  NOT NULL,           -- retail, wholesale, enterprise
    region       VARCHAR(100),
    country      VARCHAR(100),
    created_at   TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at   TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ─────────────────────────────────────────────────────────────
-- Dimension: Product
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dim_product (
    product_id   VARCHAR(50)     PRIMARY KEY,
    category     VARCHAR(100)    NOT NULL,
    subcategory  VARCHAR(100),
    brand        VARCHAR(100),
    unit_cost    DECIMAL(10, 2),
    created_at   TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ─────────────────────────────────────────────────────────────
-- Fact: Transactions
-- Central table; rows reference all three dimensions.
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_id   VARCHAR(100)    PRIMARY KEY,
    customer_id      VARCHAR(50)     NOT NULL REFERENCES dim_customer(customer_id),
    product_id       VARCHAR(50)     NOT NULL REFERENCES dim_product(product_id),
    time_id          INTEGER         NOT NULL REFERENCES dim_time(time_id),
    quantity         INTEGER         NOT NULL CHECK (quantity > 0),
    unit_price       DECIMAL(10, 2)  NOT NULL CHECK (unit_price > 0),
    total_amount     DECIMAL(12, 2)  NOT NULL CHECK (total_amount > 0),
    discount_amount  DECIMAL(10, 2)  NOT NULL DEFAULT 0,
    store_id         VARCHAR(50),
    region           VARCHAR(100),
    processed_at     TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ─────────────────────────────────────────────────────────────
-- Aggregate: Daily Metrics
-- Pre-computed per pipeline run; dramatically speeds up dashboards.
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS agg_daily_metrics (
    metric_id          SERIAL PRIMARY KEY,
    date               DATE            NOT NULL,
    customer_segment   VARCHAR(50),
    region             VARCHAR(100),
    total_transactions INTEGER         NOT NULL DEFAULT 0,
    total_revenue      DECIMAL(15, 2)  NOT NULL DEFAULT 0,
    avg_order_value    DECIMAL(10, 2),
    unique_customers   INTEGER         NOT NULL DEFAULT 0,
    processed_at       TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_daily_metrics UNIQUE (date, customer_segment, region)
);

-- ─────────────────────────────────────────────────────────────
-- Operational: Pipeline Run Tracking
-- Every pipeline execution writes one row here for observability.
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id                  SERIAL PRIMARY KEY,
    run_timestamp           TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    status                  VARCHAR(50)     NOT NULL,   -- RUNNING, SUCCESS, FAILED
    records_processed       INTEGER,
    records_failed          INTEGER,
    processing_time_seconds DECIMAL(10, 2),
    partition_count         INTEGER,
    error_message           TEXT,
    pipeline_version        VARCHAR(20)
);

-- ─────────────────────────────────────────────────────────────
-- Operational: Data Quality Results
-- One row per validation check per pipeline run.
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS data_quality_results (
    result_id    SERIAL PRIMARY KEY,
    run_id       INTEGER         REFERENCES pipeline_runs(run_id),
    check_name   VARCHAR(100)    NOT NULL,
    stage        VARCHAR(50)     NOT NULL,   -- RAW, PROCESSED
    status       VARCHAR(20)     NOT NULL,   -- PASSED, FAILED, WARNING
    metric_value DECIMAL(15, 4),
    threshold    DECIMAL(15, 4),
    message      TEXT,
    checked_at   TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP
);
