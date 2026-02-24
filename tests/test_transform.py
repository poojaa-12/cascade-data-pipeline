"""
test_transform.py — Unit tests for scripts/transform.py

Tests verify transformation logic in isolation using small, known DataFrames.
No real Spark cluster or external dependencies needed.
"""

import datetime
from decimal import Decimal

import pytest
from pyspark.sql import Row
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from scripts.transform import (
    apply_intelligent_partitioning,
    clean_raw_transactions,
    compute_daily_aggregates,
    compute_derived_metrics,
    enrich_with_time_features,
)

# ─────────────────────────────────────────────────────────────
# Fixtures
# ─────────────────────────────────────────────────────────────

RAW_SCHEMA = StructType([
    StructField("transaction_id",   StringType(),       False),
    StructField("customer_id",      StringType(),       False),
    StructField("product_id",       StringType(),       False),
    StructField("transaction_date", DateType(),         False),
    StructField("quantity",         IntegerType(),      False),
    StructField("unit_price",       DecimalType(10, 2), False),
    StructField("total_amount",     DecimalType(12, 2), False),
    StructField("discount_amount",  DecimalType(10, 2), True),
    StructField("store_id",         StringType(),       True),
    StructField("region",           StringType(),       True),
    StructField("customer_segment", StringType(),       True),
    StructField("category",         StringType(),       True),
    StructField("subcategory",      StringType(),       True),
    StructField("brand",            StringType(),       True),
])


def make_raw_df(spark, rows):
    return spark.createDataFrame(rows, schema=RAW_SCHEMA)


def sample_rows():
    d = datetime.date(2025, 1, 15)
    return [
        Row("TXN001", "CUST1", "PROD1", d, 2, Decimal("19.99"), Decimal("39.98"),
            Decimal("2.00"), "STR01", "NORTH_EAST", "retail", "Electronics", "Phones", "BrandA"),
        Row("TXN002", "CUST2", "PROD2", d, 5, Decimal("9.99"), Decimal("49.95"),
            None,          "STR02", "WEST",       "wholesale", "Clothing", "Shirts", "BrandB"),
    ]


# ─────────────────────────────────────────────────────────────
# clean_raw_transactions
# ─────────────────────────────────────────────────────────────

class TestCleanRawTransactions:
    def test_removes_duplicates(self, spark):
        rows = sample_rows() + sample_rows()   # deliberate duplicates
        df   = make_raw_df(spark, rows)
        out  = clean_raw_transactions(df)
        assert out.count() == 2

    def test_fills_null_discount(self, spark):
        df  = make_raw_df(spark, sample_rows())
        out = clean_raw_transactions(df)
        # TXN002 had None discount — should be 0
        row = out.filter("transaction_id = 'TXN002'").first()
        assert float(row["discount_amount"]) == 0.0

    def test_normalises_segment_to_lowercase(self, spark):
        rows = [
            Row("TXN003", "CUST3", "PROD3", datetime.date(2025, 2, 1), 1,
                Decimal("10.00"), Decimal("10.00"), None, None, None,
                "RETAIL", "Electronics", None, None)
        ]
        df  = make_raw_df(spark, rows)
        out = clean_raw_transactions(df)
        row = out.first()
        assert row["customer_segment"] == "retail"

    def test_drops_rows_with_null_transaction_id(self, spark):
        rows = [
            Row(None, "CUST1", "PROD1", datetime.date(2025, 1, 1), 1,
                Decimal("5.00"), Decimal("5.00"), None, None, None, "retail", None, None, None)
        ]
        df  = make_raw_df(spark, rows)
        out = clean_raw_transactions(df)
        assert out.count() == 0

    def test_normalises_region_to_uppercase(self, spark):
        rows = [
            Row("TXN004", "CUST4", "PROD4", datetime.date(2025, 3, 1), 1,
                Decimal("10.00"), Decimal("10.00"), None, None, "west",
                "retail", "Food", None, None)
        ]
        df  = make_raw_df(spark, rows)
        out = clean_raw_transactions(df)
        assert out.first()["region"] == "WEST"


# ─────────────────────────────────────────────────────────────
# enrich_with_time_features
# ─────────────────────────────────────────────────────────────

class TestEnrichWithTimeFeatures:
    def test_year_month_quarter(self, spark):
        df  = make_raw_df(spark, sample_rows())
        df  = clean_raw_transactions(df)
        out = enrich_with_time_features(df)
        row = out.filter("transaction_id = 'TXN001'").first()
        assert row["year"]    == 2025
        assert row["month"]   == 1
        assert row["quarter"] == 1

    def test_is_weekend_false_for_wednesday(self, spark):
        # 2025-01-15 is a Wednesday
        df  = make_raw_df(spark, sample_rows())
        df  = clean_raw_transactions(df)
        out = enrich_with_time_features(df)
        row = out.first()
        assert row["is_weekend"] is False

    def test_is_weekend_true_for_saturday(self, spark):
        rows = [
            Row("TXN005", "CUST5", "PROD5", datetime.date(2025, 1, 18), 1,
                Decimal("10.00"), Decimal("10.00"), None, None, None,
                "retail", "Food", None, None)
        ]
        df  = make_raw_df(spark, rows)
        df  = clean_raw_transactions(df)
        out = enrich_with_time_features(df)
        assert out.first()["is_weekend"] is True


# ─────────────────────────────────────────────────────────────
# compute_derived_metrics
# ─────────────────────────────────────────────────────────────

class TestComputeDerivedMetrics:
    def _base_df(self, spark):
        df = make_raw_df(spark, sample_rows())
        df = clean_raw_transactions(df)
        return enrich_with_time_features(df)

    def test_net_amount_subtracts_discount(self, spark):
        out = compute_derived_metrics(self._base_df(spark))
        row = out.filter("transaction_id = 'TXN001'").first()
        # 39.98 - 2.00 = 37.98
        assert abs(float(row["net_amount"]) - 37.98) < 0.01

    def test_net_amount_equals_total_when_no_discount(self, spark):
        out = compute_derived_metrics(self._base_df(spark))
        row = out.filter("transaction_id = 'TXN002'").first()
        assert abs(float(row["net_amount"]) - float(row["total_amount"])) < 0.01

    def test_customer_running_revenue_non_negative(self, spark):
        out = compute_derived_metrics(self._base_df(spark))
        for row in out.collect():
            assert float(row["customer_running_revenue"]) >= 0


# ─────────────────────────────────────────────────────────────
# apply_intelligent_partitioning
# ─────────────────────────────────────────────────────────────

class TestApplyIntelligentPartitioning:
    def test_returns_correct_partition_count(self, spark):
        df  = make_raw_df(spark, sample_rows())
        df  = clean_raw_transactions(df)
        out = apply_intelligent_partitioning(df, num_partitions=2)
        assert out.rdd.getNumPartitions() == 2

    def test_row_count_unchanged_after_repartition(self, spark):
        df      = make_raw_df(spark, sample_rows())
        df      = clean_raw_transactions(df)
        before  = df.count()
        after   = apply_intelligent_partitioning(df, num_partitions=4).count()
        assert before == after


# ─────────────────────────────────────────────────────────────
# compute_daily_aggregates
# ─────────────────────────────────────────────────────────────

class TestComputeDailyAggregates:
    def test_aggregates_produce_one_row_per_date_segment_region(self, spark):
        df  = make_raw_df(spark, sample_rows())
        df  = clean_raw_transactions(df)
        df  = enrich_with_time_features(df)
        df  = compute_derived_metrics(df)
        agg = compute_daily_aggregates(df)
        # Both sample rows are on the same date but different segments — 2 groups
        assert agg.count() == 2

    def test_total_transactions_matches_input(self, spark):
        df  = make_raw_df(spark, sample_rows())
        df  = clean_raw_transactions(df)
        df  = enrich_with_time_features(df)
        df  = compute_derived_metrics(df)
        agg = compute_daily_aggregates(df)
        total = agg.agg({"total_transactions": "sum"}).first()[0]
        assert total == 2

    def test_total_revenue_positive(self, spark):
        df  = make_raw_df(spark, sample_rows())
        df  = clean_raw_transactions(df)
        df  = enrich_with_time_features(df)
        df  = compute_derived_metrics(df)
        agg = compute_daily_aggregates(df)
        for row in agg.collect():
            assert float(row["total_revenue"]) > 0
