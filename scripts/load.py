"""
load.py — Optimized PostgreSQL loading layer for the Cascade pipeline.

Design choices:
  1. Batch inserts (10 000 rows/batch) — trades a small latency penalty for
     dramatically lower per-row overhead compared to individual INSERTs.
  2. Upsert semantics (INSERT … ON CONFLICT DO UPDATE) — makes every pipeline
     run idempotent. Re-running after a failure won't produce duplicates.
  3. Dimension tables are loaded before fact tables to honour FK constraints.
  4. Connection pooling via psycopg2 is managed by the caller (pipeline.py),
     but each function accepts an explicit connection so it can be tested in
     isolation with a mock connection.
  5. All writes are wrapped in explicit transactions; failures roll back cleanly.
"""

import logging
import os
from contextlib import contextmanager
from typing import Any, Dict, Generator, List, Optional

import psycopg2
import psycopg2.extras
import yaml
from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)

DEFAULT_BATCH_SIZE = 10_000


# ─────────────────────────────────────────────────────────────
# Connection management
# ─────────────────────────────────────────────────────────────

def build_connection_string(config: Dict[str, Any]) -> str:
    """Construct a psycopg2 DSN from config dict.

    Password can live in the config dict or in the DB_PASSWORD env var.
    """
    password = config.get("password", "") or os.getenv("DB_PASSWORD", "")
    # Strip literal "${DB_PASSWORD}" placeholder if someone copied the example
    if password.startswith("${"):
        password = os.getenv("DB_PASSWORD", "")

    return (
        f"host={config['host']} "
        f"port={config.get('port', 5432)} "
        f"dbname={config['database']} "
        f"user={config['username']} "
        f"password={password} "
        f"connect_timeout={config.get('connect_timeout', 30)}"
    )


def load_db_config(config_path: str) -> Dict[str, Any]:
    """Read database config from a YAML file."""
    with open(config_path) as fh:
        return yaml.safe_load(fh)


@contextmanager
def get_connection(db_config: Dict[str, Any]) -> Generator[psycopg2.extensions.connection, None, None]:
    """Context manager that yields a psycopg2 connection and rolls back on error."""
    dsn = build_connection_string(db_config)
    conn = psycopg2.connect(dsn)
    conn.autocommit = False
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def initialize_schema(conn: psycopg2.extensions.connection, schema_path: str) -> None:
    """Execute schema.sql and indexes.sql to set up (or verify) the DB schema."""
    import os
    index_path = os.path.join(os.path.dirname(schema_path), "indexes.sql")

    with conn.cursor() as cur:
        logger.info("Applying schema from '%s'", schema_path)
        with open(schema_path) as fh:
            cur.execute(fh.read())

        if os.path.exists(index_path):
            logger.info("Applying indexes from '%s'", index_path)
            with open(index_path) as fh:
                cur.execute(fh.read())

    conn.commit()
    logger.info("Schema initialization complete")


# ─────────────────────────────────────────────────────────────
# Dimension loaders
# ─────────────────────────────────────────────────────────────

def load_time_dimension(conn: psycopg2.extensions.connection, df: DataFrame) -> int:
    """Upsert time dimension rows from *df* (must have time feature columns)."""
    rows = (
        df.select(
            "transaction_date",
            "year", "quarter", "month", "week", "day_of_week", "is_weekend",
        )
        .distinct()
        .collect()
    )

    sql = """
        INSERT INTO dim_time (date, year, quarter, month, week, day_of_week, is_weekend)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (date) DO NOTHING
    """
    data = [
        (
            r["transaction_date"],
            int(r["year"]),
            int(r["quarter"]),
            int(r["month"]),
            int(r["week"]),
            int(r["day_of_week"]),
            bool(r["is_weekend"]),
        )
        for r in rows
    ]

    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, sql, data, page_size=DEFAULT_BATCH_SIZE)

    logger.info("Upserted %d time dimension rows", len(data))
    return len(data)


def load_customer_dimension(conn: psycopg2.extensions.connection, df: DataFrame) -> int:
    """Upsert customer dimension rows. Updates segment/region if the customer already exists."""
    rows = (
        df.select("customer_id", "customer_segment", "region")
          .filter("customer_id IS NOT NULL")
          .distinct()
          .collect()
    )

    sql = """
        INSERT INTO dim_customer (customer_id, segment, region)
        VALUES (%s, %s, %s)
        ON CONFLICT (customer_id) DO UPDATE SET
            segment    = EXCLUDED.segment,
            region     = EXCLUDED.region,
            updated_at = CURRENT_TIMESTAMP
    """
    data = [
        (r["customer_id"], r["customer_segment"] or "unknown", r["region"])
        for r in rows
    ]

    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, sql, data, page_size=DEFAULT_BATCH_SIZE)

    logger.info("Upserted %d customer dimension rows", len(data))
    return len(data)


def load_product_dimension(conn: psycopg2.extensions.connection, df: DataFrame) -> int:
    """Upsert product dimension rows."""
    rows = (
        df.select("product_id", "category", "subcategory", "brand", "unit_cost")
          .filter("product_id IS NOT NULL")
          .distinct()
          .collect()
    )

    sql = """
        INSERT INTO dim_product (product_id, category, subcategory, brand, unit_cost)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (product_id) DO UPDATE SET
            category    = EXCLUDED.category,
            subcategory = EXCLUDED.subcategory,
            brand       = EXCLUDED.brand,
            unit_cost   = EXCLUDED.unit_cost
    """
    data = [
        (r["product_id"], r["category"] or "Unknown", r["subcategory"], r["brand"],
         float(r["unit_cost"]) if r["unit_cost"] is not None else None)
        for r in rows
    ]

    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, sql, data, page_size=DEFAULT_BATCH_SIZE)

    logger.info("Upserted %d product dimension rows", len(data))
    return len(data)


# ─────────────────────────────────────────────────────────────
# Fact and aggregate loaders
# ─────────────────────────────────────────────────────────────

def load_transactions(
    conn: psycopg2.extensions.connection,
    df: DataFrame,
    batch_size: int = DEFAULT_BATCH_SIZE,
    checkpoint_interval: int = 50_000,
) -> int:
    """Batch-insert fact_transactions rows with upsert semantics.

    Processes *df* in Python-side batches of *batch_size* to bound memory.
    Logs progress every *checkpoint_interval* rows.
    """
    sql = """
        INSERT INTO fact_transactions (
            transaction_id, customer_id, product_id, time_id,
            quantity, unit_price, total_amount, discount_amount,
            store_id, region
        )
        SELECT
            %(transaction_id)s,
            %(customer_id)s,
            %(product_id)s,
            (SELECT time_id FROM dim_time WHERE date = %(transaction_date)s),
            %(quantity)s,
            %(unit_price)s,
            %(total_amount)s,
            %(discount_amount)s,
            %(store_id)s,
            %(region)s
        ON CONFLICT (transaction_id) DO UPDATE SET
            quantity        = EXCLUDED.quantity,
            unit_price      = EXCLUDED.unit_price,
            total_amount    = EXCLUDED.total_amount,
            discount_amount = EXCLUDED.discount_amount,
            processed_at    = CURRENT_TIMESTAMP
    """

    total_loaded = 0
    batch: List[Dict[str, Any]] = []

    with conn.cursor() as cur:
        for row in df.toLocalIterator():
            batch.append({
                "transaction_id":  row["transaction_id"],
                "customer_id":     row["customer_id"],
                "product_id":      row["product_id"],
                "transaction_date": row["transaction_date"],
                "quantity":        int(row["quantity"]),
                "unit_price":      float(row["unit_price"]),
                "total_amount":    float(row["total_amount"]),
                "discount_amount": float(row["discount_amount"] or 0),
                "store_id":        row.get("store_id"),
                "region":          row.get("region"),
            })

            if len(batch) >= batch_size:
                psycopg2.extras.execute_batch(cur, sql, batch, page_size=batch_size)
                total_loaded += len(batch)
                batch = []

                if total_loaded % checkpoint_interval == 0:
                    logger.info("Checkpoint: %d transactions loaded", total_loaded)

        # Flush remaining rows
        if batch:
            psycopg2.extras.execute_batch(cur, sql, batch, page_size=batch_size)
            total_loaded += len(batch)

    logger.info("Loaded %d transactions total", total_loaded)
    return total_loaded


def load_daily_aggregates(
    conn: psycopg2.extensions.connection,
    agg_df: DataFrame,
) -> int:
    """Upsert pre-computed daily aggregate metrics."""
    rows = agg_df.collect()

    sql = """
        INSERT INTO agg_daily_metrics
            (date, customer_segment, region, total_transactions,
             total_revenue, avg_order_value, unique_customers)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (date, customer_segment, region) DO UPDATE SET
            total_transactions = EXCLUDED.total_transactions,
            total_revenue      = EXCLUDED.total_revenue,
            avg_order_value    = EXCLUDED.avg_order_value,
            unique_customers   = EXCLUDED.unique_customers,
            processed_at       = CURRENT_TIMESTAMP
    """
    data = [
        (
            r["date"],
            r["customer_segment"],
            r["region"],
            int(r["total_transactions"]),
            float(r["total_revenue"]),
            float(r["avg_order_value"]) if r["avg_order_value"] is not None else None,
            int(r["unique_customers"]),
        )
        for r in rows
    ]

    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, sql, data, page_size=DEFAULT_BATCH_SIZE)

    logger.info("Upserted %d daily aggregate rows", len(data))
    return len(data)


# ─────────────────────────────────────────────────────────────
# Pipeline run tracking
# ─────────────────────────────────────────────────────────────

def record_pipeline_run(
    conn: psycopg2.extensions.connection,
    status: str,
    records_processed: int,
    records_failed: int,
    processing_time_seconds: float,
    partition_count: int,
    error_message: Optional[str] = None,
    pipeline_version: str = "1.0.0",
) -> int:
    """Insert a pipeline_runs row. Returns the new run_id."""
    sql = """
        INSERT INTO pipeline_runs
            (status, records_processed, records_failed, processing_time_seconds,
             partition_count, error_message, pipeline_version)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        RETURNING run_id
    """
    with conn.cursor() as cur:
        cur.execute(sql, (
            status,
            records_processed,
            records_failed,
            processing_time_seconds,
            partition_count,
            error_message,
            pipeline_version,
        ))
        run_id = cur.fetchone()[0]

    logger.info("Recorded pipeline run: run_id=%d, status=%s", run_id, status)
    return run_id


def record_validation_results(
    conn: psycopg2.extensions.connection,
    run_id: int,
    results: List[Any],
) -> None:
    """Persist ValidationResult objects to data_quality_results."""
    sql = """
        INSERT INTO data_quality_results
            (run_id, check_name, stage, status, metric_value, threshold, message)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """
    data = [
        (
            run_id,
            r.check_name,
            r.stage,
            r.status.value,
            r.metric_value,
            r.threshold,
            r.message,
        )
        for r in results
    ]
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, sql, data)

    logger.debug("Recorded %d validation results for run_id=%d", len(data), run_id)
