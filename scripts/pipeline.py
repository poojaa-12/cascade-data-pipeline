"""
pipeline.py — Main orchestrator for the Cascade Distributed Data Pipeline.

Entry point:
    python scripts/pipeline.py [--config config/pipeline_config.yaml]
                               [--db-config config/db_config.yaml]
                               [--input-path data/raw/]
                               [--dry-run]

Pipeline stages (in order):
    1. Initialize Spark session with cluster-optimized settings
    2. Extract raw retail data
    3. Validate raw data (abort on FAILED checks)
    4. Transform: clean → enrich → partition intelligently
    5. Validate processed data
    6. Load dimensions, facts, and aggregates to PostgreSQL
    7. Record pipeline run metadata and quality results
    8. Write summary report to output/
"""

import argparse
import json
import logging
import logging.handlers
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional

import yaml
from pyspark.sql import SparkSession

# Local modules
sys.path.insert(0, str(Path(__file__).parent.parent))
from scripts.extract import extract_dimension_data, extract_transactions
from scripts.load import (
    get_connection,
    initialize_schema,
    load_customer_dimension,
    load_daily_aggregates,
    load_db_config,
    load_product_dimension,
    load_time_dimension,
    load_transactions,
    record_pipeline_run,
    record_validation_results,
)
from scripts.transform import run_transformations
from scripts.validate import validate_processed, validate_raw

PIPELINE_VERSION = "1.0.0"


# ─────────────────────────────────────────────────────────────
# Logging setup
# ─────────────────────────────────────────────────────────────

def configure_logging(log_dir: str, level: str = "INFO") -> None:
    log_path = Path(log_dir)
    log_path.mkdir(parents=True, exist_ok=True)

    log_file = log_path / f"pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))

    fmt = logging.Formatter("%(asctime)s [%(levelname)-8s] %(name)s: %(message)s")

    # Console handler
    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    root.addHandler(ch)

    # Rotating file handler
    fh = logging.handlers.TimedRotatingFileHandler(
        log_file, when="midnight", backupCount=30
    )
    fh.setFormatter(fmt)
    root.addHandler(fh)

    logging.getLogger("py4j").setLevel(logging.WARNING)
    logging.getLogger("pyspark").setLevel(logging.WARNING)


# ─────────────────────────────────────────────────────────────
# Spark session factory
# ─────────────────────────────────────────────────────────────

def create_spark_session(spark_config: Dict[str, Any]) -> SparkSession:
    """Build a SparkSession with settings tuned for the pipeline workload."""
    logger = logging.getLogger(__name__)

    builder = (
        SparkSession.builder
        .appName(spark_config.get("app_name", "CascadeDataPipeline"))
        .master(spark_config.get("master", "local[*]"))
        .config("spark.executor.memory",                    spark_config.get("executor_memory", "4g"))
        .config("spark.driver.memory",                      spark_config.get("driver_memory", "2g"))
        .config("spark.executor.cores",                     spark_config.get("executor_cores", 4))
        .config("spark.sql.shuffle.partitions",             spark_config.get("shuffle_partitions", 16))
        .config("spark.sql.adaptive.enabled",               spark_config.get("adaptive_query_execution", True))
        .config("spark.sql.autoBroadcastJoinThreshold",
                spark_config.get("broadcast_threshold_mb", 256) * 1024 * 1024)
        # Parquet optimisations
        .config("spark.sql.parquet.compression.codec",      "snappy")
        .config("spark.sql.parquet.mergeSchema",            "false")
        # Avoid OOM on large collects
        .config("spark.driver.maxResultSize",               "2g")
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    logger.info(
        "SparkSession created: master=%s, executor_memory=%s, shuffle_partitions=%s",
        spark_config.get("master"),
        spark_config.get("executor_memory"),
        spark_config.get("shuffle_partitions"),
    )
    return spark


# ─────────────────────────────────────────────────────────────
# Configuration helpers
# ─────────────────────────────────────────────────────────────

def load_config(config_path: str) -> Dict[str, Any]:
    with open(config_path) as fh:
        return yaml.safe_load(fh)


# ─────────────────────────────────────────────────────────────
# Report writer
# ─────────────────────────────────────────────────────────────

def write_summary_report(
    output_dir: str,
    run_metadata: Dict[str, Any],
    raw_report_summary: Dict[str, int],
    processed_report_summary: Dict[str, int],
) -> None:
    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)

    report = {
        "pipeline_version": PIPELINE_VERSION,
        "run_metadata": run_metadata,
        "validation": {
            "raw": raw_report_summary,
            "processed": processed_report_summary,
        },
    }

    report_file = output_path / f"run_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(report_file, "w") as fh:
        json.dump(report, fh, indent=2, default=str)

    logging.getLogger(__name__).info("Summary report written to '%s'", report_file)


# ─────────────────────────────────────────────────────────────
# Main pipeline
# ─────────────────────────────────────────────────────────────

def run_pipeline(
    pipeline_config: Dict[str, Any],
    db_config: Optional[Dict[str, Any]],
    input_path: str,
    dry_run: bool = False,
) -> Dict[str, Any]:
    """Execute all pipeline stages and return a run metadata dict."""
    logger = logging.getLogger(__name__)
    start_time = time.time()

    spark_cfg        = pipeline_config.get("spark", {})
    partition_cfg    = pipeline_config.get("partitioning", {})
    validation_cfg   = pipeline_config.get("validation", {})
    batch_cfg        = pipeline_config.get("batch", {})
    pipeline_cfg     = pipeline_config.get("pipeline", {})

    num_partitions   = spark_cfg.get("num_partitions", 16)
    input_fmt        = pipeline_cfg.get("input_format", "csv")
    output_path      = pipeline_cfg.get("output_path", "data/processed/")
    output_fmt       = pipeline_cfg.get("output_format", "parquet")
    output_report    = pipeline_cfg.get("output_report_path", "output/")
    batch_size       = batch_cfg.get("write_batch_size", 10_000)
    checkpoint_intv  = batch_cfg.get("checkpoint_interval", 50_000)

    run_metadata: Dict[str, Any] = {
        "start_time": datetime.utcnow().isoformat(),
        "input_path": input_path,
        "status": "RUNNING",
        "records_processed": 0,
        "records_failed": 0,
        "partition_count": num_partitions,
    }

    # ── Stage 1: Spark session ────────────────────────────────
    logger.info("=" * 60)
    logger.info("CASCADE DATA PIPELINE v%s", PIPELINE_VERSION)
    logger.info("=" * 60)
    spark = create_spark_session(spark_cfg)

    try:
        # ── Stage 2: Extract ──────────────────────────────────
        logger.info("[STAGE 2] Extracting raw data from '%s'", input_path)
        raw_df = extract_transactions(spark, input_path, fmt=input_fmt)

        # Optional dimension seed files
        customers_df = None
        products_df  = None
        dim_path     = os.path.join(input_path, "dimensions")
        if Path(os.path.join(dim_path, f"customers.{input_fmt}")).exists():
            customers_df = extract_dimension_data(spark, dim_path, "customers", input_fmt)
        if Path(os.path.join(dim_path, f"products.{input_fmt}")).exists():
            products_df  = extract_dimension_data(spark, dim_path, "products", input_fmt)

        # ── Stage 3: Validate raw ─────────────────────────────
        logger.info("[STAGE 3] Validating raw data")
        raw_report = validate_raw(raw_df, validation_cfg)
        if not raw_report.passed:
            raise RuntimeError(
                f"Raw data validation FAILED. "
                f"Check logs for details. Summary: {raw_report.summary}"
            )

        # ── Stage 4: Transform ────────────────────────────────
        logger.info("[STAGE 4] Transforming data (%d partitions)", num_partitions)
        enriched_df, daily_agg_df = run_transformations(
            spark,
            raw_df,
            customers_df=customers_df,
            products_df=products_df,
            num_partitions=num_partitions,
        )

        # ── Stage 5: Validate processed ───────────────────────
        logger.info("[STAGE 5] Validating processed data")
        processed_report = validate_processed(enriched_df, validation_cfg)
        if not processed_report.passed:
            raise RuntimeError(
                f"Processed data validation FAILED. Summary: {processed_report.summary}"
            )

        # ── Stage 5b: Persist processed data as Parquet ───────
        logger.info("[STAGE 5b] Writing processed data to '%s'", output_path)
        (
            enriched_df
            .write
            .mode("overwrite")
            .partitionBy(*partition_cfg.get("partition_columns", ["transaction_date"]))
            .format(output_fmt)
            .save(output_path)
        )

        record_count = enriched_df.count()
        run_metadata["records_processed"] = record_count

        # ── Stage 6: Load to PostgreSQL ───────────────────────
        if dry_run or db_config is None:
            logger.info("[STAGE 6] DRY RUN — skipping PostgreSQL load")
        else:
            logger.info("[STAGE 6] Loading to PostgreSQL")

            schema_path = str(Path(__file__).parent.parent / "sql" / "schema.sql")

            with get_connection(db_config) as conn:
                initialize_schema(conn, schema_path)

                load_time_dimension(conn, enriched_df)
                load_customer_dimension(conn, enriched_df)
                load_product_dimension(conn, enriched_df)
                loaded = load_transactions(
                    conn, enriched_df,
                    batch_size=batch_size,
                    checkpoint_interval=checkpoint_intv,
                )
                load_daily_aggregates(conn, daily_agg_df)

                # ── Stage 7: Record run metadata ──────────────
                elapsed = time.time() - start_time
                run_id = record_pipeline_run(
                    conn,
                    status="SUCCESS",
                    records_processed=loaded,
                    records_failed=0,
                    processing_time_seconds=round(elapsed, 2),
                    partition_count=num_partitions,
                    pipeline_version=PIPELINE_VERSION,
                )
                all_results = raw_report.results + processed_report.results
                record_validation_results(conn, run_id, all_results)

        # ── Stage 8: Summary report ───────────────────────────
        elapsed = time.time() - start_time
        run_metadata.update({
            "status": "SUCCESS",
            "end_time": datetime.utcnow().isoformat(),
            "elapsed_seconds": round(elapsed, 2),
        })

        write_summary_report(
            output_report,
            run_metadata,
            raw_report.summary,
            processed_report.summary,
        )

        logger.info("=" * 60)
        logger.info("PIPELINE COMPLETE — %d records in %.1fs", record_count, elapsed)
        logger.info("=" * 60)

    except Exception as exc:
        elapsed = time.time() - start_time
        run_metadata.update({
            "status": "FAILED",
            "end_time": datetime.utcnow().isoformat(),
            "elapsed_seconds": round(elapsed, 2),
            "error": str(exc),
        })

        logger.error("Pipeline FAILED after %.1fs: %s", elapsed, exc, exc_info=True)

        if not dry_run and db_config is not None:
            try:
                with get_connection(db_config) as conn:
                    record_pipeline_run(
                        conn,
                        status="FAILED",
                        records_processed=run_metadata.get("records_processed", 0),
                        records_failed=0,
                        processing_time_seconds=round(elapsed, 2),
                        partition_count=num_partitions,
                        error_message=str(exc),
                        pipeline_version=PIPELINE_VERSION,
                    )
            except Exception as log_exc:
                logger.warning("Could not record failed run: %s", log_exc)

        raise

    finally:
        spark.stop()

    return run_metadata


# ─────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Cascade Distributed Data Pipeline",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--config",
        default="config/pipeline_config.yaml",
        help="Path to pipeline configuration YAML",
    )
    parser.add_argument(
        "--db-config",
        default=None,
        help="Path to database configuration YAML (omit for dry-run mode)",
    )
    parser.add_argument(
        "--input-path",
        default=None,
        help="Override input data path from config",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run extraction, validation, and transformation only — skip DB load",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    pipeline_cfg = load_config(args.config)

    log_cfg = pipeline_cfg.get("logging", {})
    configure_logging(
        pipeline_cfg.get("pipeline", {}).get("log_path", "logs/"),
        level=log_cfg.get("level", "INFO"),
    )

    db_cfg = None
    if args.db_config and not args.dry_run:
        db_cfg = load_db_config(args.db_config)

    input_path = args.input_path or pipeline_cfg.get("pipeline", {}).get("input_path", "data/raw/")

    run_pipeline(
        pipeline_config=pipeline_cfg,
        db_config=db_cfg,
        input_path=input_path,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    main()
