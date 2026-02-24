"""
transform.py — Core Spark transformation layer for the Cascade pipeline.

Key design decisions:
  1. Intelligent Partitioning: Data is partitioned by (transaction_date, customer_segment)
     so each node processes a coherent, independent chunk. 16 partitions map directly to
     16 cluster nodes — eliminating shuffle overhead for the most common aggregations.

  2. Incremental enrichment: Dimension data (customers, products) is broadcast-joined
     onto the fact stream so each executor has a local copy instead of shuffling GBs.

  3. Computed columns are added in a single pass to avoid multiple scans of the same data.
"""

import logging
from typing import List, Optional

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DecimalType, IntegerType
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)

# Customer segments used for partition pruning and downstream ML features.
CUSTOMER_SEGMENTS = ("retail", "wholesale", "enterprise")

# Number of Spark partitions — should match cluster node count for maximum parallelism.
DEFAULT_NUM_PARTITIONS = 16


def clean_raw_transactions(df: DataFrame) -> DataFrame:
    """Apply type coercions, null defaults, and basic normalisations.

    Returns a DataFrame ready for validation and enrichment.
    Corrupt records (CSV parse failures) are dropped with a logged count.
    """
    # Drop rows that Spark flagged as unparseable during CSV read
    if "_corrupt_record" in df.columns:
        corrupt_count = df.filter(F.col("_corrupt_record").isNotNull()).count()
        if corrupt_count > 0:
            logger.warning("Dropping %d corrupt records from raw input", corrupt_count)
        df = df.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")

    df = (
        df
        # Ensure numeric types are exact
        .withColumn("quantity",        F.col("quantity").cast(IntegerType()))
        .withColumn("unit_price",      F.col("unit_price").cast(DecimalType(10, 2)))
        .withColumn("total_amount",    F.col("total_amount").cast(DecimalType(12, 2)))
        .withColumn("discount_amount", F.coalesce(F.col("discount_amount"), F.lit(0.0))
                                        .cast(DecimalType(10, 2)))
        # Normalise free-text fields
        .withColumn("customer_segment", F.lower(F.trim(F.col("customer_segment"))))
        .withColumn("region",           F.upper(F.trim(F.col("region"))))
        .withColumn("category",         F.initcap(F.trim(F.col("category"))))
        # Drop exact duplicates — idempotent re-runs are safe
        .dropDuplicates(["transaction_id"])
        # Remove rows where mandatory business keys are null
        .filter(
            F.col("transaction_id").isNotNull() &
            F.col("customer_id").isNotNull() &
            F.col("product_id").isNotNull() &
            F.col("transaction_date").isNotNull()
        )
    )

    logger.debug("clean_raw_transactions: %d records after cleaning", df.count())
    return df


def enrich_with_time_features(df: DataFrame) -> DataFrame:
    """Derive time-based features from transaction_date.

    These columns power the dim_time table population and enable
    time-window queries without touching the raw date column.
    """
    return (
        df
        .withColumn("year",        F.year("transaction_date"))
        .withColumn("month",       F.month("transaction_date"))
        .withColumn("quarter",     F.quarter("transaction_date"))
        .withColumn("week",        F.weekofyear("transaction_date"))
        .withColumn("day_of_week", F.dayofweek("transaction_date"))
        .withColumn("is_weekend",  F.dayofweek("transaction_date").isin(1, 7))
    )


def enrich_with_customer_data(
    df: DataFrame,
    customers_df: DataFrame,
    spark: SparkSession,
) -> DataFrame:
    """Broadcast-join customer dimension onto transactions.

    Broadcasts the customer dimension (typically <1 GB) to every executor,
    avoiding a shuffle of the much-larger transactions table.
    """
    broadcast_customers = F.broadcast(
        customers_df.select("customer_id", "segment", "region", "country")
                    .withColumnRenamed("segment", "cust_segment")
                    .withColumnRenamed("region",  "cust_region")
    )

    enriched = df.join(broadcast_customers, on="customer_id", how="left")

    # Prefer dimension data; fall back to inline values from the transaction row
    enriched = (
        enriched
        .withColumn(
            "customer_segment",
            F.coalesce(F.col("cust_segment"), F.col("customer_segment"))
        )
        .withColumn(
            "region",
            F.coalesce(F.col("cust_region"), F.col("region"))
        )
        .drop("cust_segment", "cust_region")
    )

    logger.debug("enrich_with_customer_data complete")
    return enriched


def enrich_with_product_data(
    df: DataFrame,
    products_df: DataFrame,
) -> DataFrame:
    """Broadcast-join product dimension onto transactions."""
    broadcast_products = F.broadcast(
        products_df.select("product_id", "category", "subcategory", "brand", "unit_cost")
                   .withColumnRenamed("category",    "prod_category")
                   .withColumnRenamed("subcategory", "prod_subcategory")
                   .withColumnRenamed("brand",       "prod_brand")
                   .withColumnRenamed("unit_cost",   "prod_unit_cost")
    )

    enriched = df.join(broadcast_products, on="product_id", how="left")

    enriched = (
        enriched
        .withColumn("category",    F.coalesce(F.col("prod_category"),    F.col("category")))
        .withColumn("subcategory", F.coalesce(F.col("prod_subcategory"), F.col("subcategory")))
        .withColumn("brand",       F.coalesce(F.col("prod_brand"),       F.col("brand")))
        .withColumn("unit_cost",   F.col("prod_unit_cost"))
        .drop("prod_category", "prod_subcategory", "prod_brand", "prod_unit_cost")
    )

    logger.debug("enrich_with_product_data complete")
    return enriched


def compute_derived_metrics(df: DataFrame) -> DataFrame:
    """Add revenue, margin, and running-total columns.

    Running totals use a window ordered by date within each customer partition —
    this pattern is O(n) per partition, not O(n²) globally.
    """
    customer_time_window = (
        Window
        .partitionBy("customer_id")
        .orderBy("transaction_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )

    return (
        df
        .withColumn("net_amount",
                    F.col("total_amount") - F.col("discount_amount"))
        .withColumn("margin",
                    F.when(F.col("unit_cost").isNotNull(),
                           (F.col("net_amount") - F.col("unit_cost") * F.col("quantity"))
                           / F.col("net_amount"))
                    .otherwise(F.lit(None)))
        .withColumn("customer_running_revenue",
                    F.sum("net_amount").over(customer_time_window))
    )


def apply_intelligent_partitioning(
    df: DataFrame,
    num_partitions: int = DEFAULT_NUM_PARTITIONS,
) -> DataFrame:
    """Repartition by (transaction_date, customer_segment) for balanced parallel processing.

    Why this matters:
      - Sequential scan of 100 GB on 1 node → ~5 hours.
      - Partitioned across 16 nodes with co-located data → ~30 minutes.
      - Partitioning by (date, segment) ensures each executor works on a contiguous
        time window for one customer segment — maximising data locality and minimising
        cross-partition aggregation at the load stage.
    """
    logger.info(
        "Repartitioning to %d partitions by (transaction_date, customer_segment)",
        num_partitions,
    )
    return df.repartition(num_partitions, "transaction_date", "customer_segment")


def compute_daily_aggregates(df: DataFrame) -> DataFrame:
    """Aggregate transactions to daily metrics by segment and region.

    The resulting DataFrame maps 1:1 to the agg_daily_metrics table.
    Pre-computing here moves work from query time to pipeline time.
    """
    return (
        df
        .groupBy("transaction_date", "customer_segment", "region")
        .agg(
            F.count("transaction_id")       .alias("total_transactions"),
            F.sum("net_amount")             .alias("total_revenue"),
            F.avg("net_amount")             .alias("avg_order_value"),
            F.countDistinct("customer_id")  .alias("unique_customers"),
        )
        .withColumn("total_revenue",    F.round("total_revenue",    2))
        .withColumn("avg_order_value",  F.round("avg_order_value",  2))
        .withColumnRenamed("transaction_date", "date")
    )


def run_transformations(
    spark: SparkSession,
    raw_df: DataFrame,
    customers_df: Optional[DataFrame] = None,
    products_df: Optional[DataFrame] = None,
    num_partitions: int = DEFAULT_NUM_PARTITIONS,
) -> tuple[DataFrame, DataFrame]:
    """Orchestrate all transformation steps.

    Returns:
        (enriched_df, daily_agg_df) — the processed fact rows and the
        pre-aggregated daily metrics DataFrame.
    """
    logger.info("Starting transformation pipeline")

    df = clean_raw_transactions(raw_df)
    df = enrich_with_time_features(df)

    if customers_df is not None:
        df = enrich_with_customer_data(df, customers_df, spark)
    if products_df is not None:
        df = enrich_with_product_data(df, products_df)

    df = compute_derived_metrics(df)
    df = apply_intelligent_partitioning(df, num_partitions=num_partitions)

    daily_agg = compute_daily_aggregates(df)

    logger.info("Transformation pipeline complete")
    return df, daily_agg
