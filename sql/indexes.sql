-- Cascade Data Pipeline — Index Strategy
--
-- Design rationale:
--   1. Support the most common analytical query patterns (customer+time, region+time).
--   2. Cover foreign key columns to avoid sequential scans on JOINs.
--   3. Use partial/composite indexes where selectivity is highest.
--   4. CONCURRENTLY so indexes can be built without locking production tables.

-- ─────────────────────────────────────────────────────────────
-- fact_transactions — single-column FK indexes
-- ─────────────────────────────────────────────────────────────
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tx_customer
    ON fact_transactions (customer_id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tx_time
    ON fact_transactions (time_id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tx_product
    ON fact_transactions (product_id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tx_region
    ON fact_transactions (region);

-- ─────────────────────────────────────────────────────────────
-- fact_transactions — composite indexes for common JOIN patterns
-- ─────────────────────────────────────────────────────────────
-- "What did customer X buy over time?" — drives customer journey queries
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tx_customer_time
    ON fact_transactions (customer_id, time_id);

-- "Regional revenue by date range" — powers regional dashboards
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tx_region_time
    ON fact_transactions (region, time_id);

-- "Product performance within a time window"
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tx_product_time
    ON fact_transactions (product_id, time_id);

-- ─────────────────────────────────────────────────────────────
-- agg_daily_metrics — primary access pattern: recent dates first
-- ─────────────────────────────────────────────────────────────
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_daily_metrics_date
    ON agg_daily_metrics (date DESC);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_daily_metrics_segment_date
    ON agg_daily_metrics (customer_segment, date DESC);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_daily_metrics_region_date
    ON agg_daily_metrics (region, date DESC);

-- ─────────────────────────────────────────────────────────────
-- dim_time — date lookup (used for every JOIN from fact table)
-- ─────────────────────────────────────────────────────────────
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_dim_time_date
    ON dim_time (date);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_dim_time_year_month
    ON dim_time (year, month);

-- ─────────────────────────────────────────────────────────────
-- dim_customer — segment filtering
-- ─────────────────────────────────────────────────────────────
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_dim_customer_segment
    ON dim_customer (segment);

-- ─────────────────────────────────────────────────────────────
-- data_quality_results — fast lookup per run / check
-- ─────────────────────────────────────────────────────────────
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_dq_run_id
    ON data_quality_results (run_id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_dq_status
    ON data_quality_results (status) WHERE status = 'FAILED';
