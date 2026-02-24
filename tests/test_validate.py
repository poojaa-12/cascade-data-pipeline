"""
test_validate.py — Unit tests for scripts/validate.py

Each check function is tested against DataFrames constructed to produce
known PASSED / FAILED / WARNING outcomes.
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

from scripts.validate import (
    CheckStatus,
    ValidationReport,
    check_customer_segments,
    check_duplicate_keys,
    check_not_empty,
    check_null_rates,
    check_numeric_ranges,
    check_partition_balance,
    check_required_columns,
    check_schema_drift,
    validate_raw,
)

# ─────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────

SIMPLE_SCHEMA = StructType([
    StructField("transaction_id",   StringType(),       True),
    StructField("customer_id",      StringType(),       True),
    StructField("product_id",       StringType(),       True),
    StructField("transaction_date", DateType(),         True),
    StructField("quantity",         IntegerType(),      True),
    StructField("unit_price",       DecimalType(10, 2), True),
    StructField("total_amount",     DecimalType(12, 2), True),
    StructField("customer_segment", StringType(),       True),
])


def make_df(spark, rows):
    return spark.createDataFrame(rows, schema=SIMPLE_SCHEMA)


def good_row(txn_id="TXN001", cust="CUST1", prod="PROD1",
             segment="retail", qty=1, price=Decimal("9.99"), total=Decimal("9.99")):
    return Row(txn_id, cust, prod, datetime.date(2025, 6, 1),
               qty, price, total, segment)


# ─────────────────────────────────────────────────────────────
# check_not_empty
# ─────────────────────────────────────────────────────────────

class TestCheckNotEmpty:
    def test_passes_with_data(self, spark):
        df     = make_df(spark, [good_row()])
        result = check_not_empty(df, "RAW")
        assert result.status == CheckStatus.PASSED

    def test_fails_with_empty_df(self, spark):
        df     = make_df(spark, [])
        result = check_not_empty(df, "RAW")
        assert result.status == CheckStatus.FAILED


# ─────────────────────────────────────────────────────────────
# check_required_columns
# ─────────────────────────────────────────────────────────────

class TestCheckRequiredColumns:
    def test_passes_when_all_present(self, spark):
        df     = make_df(spark, [good_row()])
        result = check_required_columns(df, "RAW", ["transaction_id", "customer_id"])
        assert result.status == CheckStatus.PASSED

    def test_fails_when_column_missing(self, spark):
        df     = make_df(spark, [good_row()])
        result = check_required_columns(df, "RAW", ["transaction_id", "nonexistent_col"])
        assert result.status == CheckStatus.FAILED
        assert "nonexistent_col" in result.message


# ─────────────────────────────────────────────────────────────
# check_null_rates
# ─────────────────────────────────────────────────────────────

class TestCheckNullRates:
    def test_passes_when_no_nulls(self, spark):
        df      = make_df(spark, [good_row("TXN001"), good_row("TXN002")])
        results = check_null_rates(df, "RAW", ["transaction_id"], max_null_pct=0.05)
        assert all(r.status == CheckStatus.PASSED for r in results)

    def test_fails_when_null_rate_exceeds_threshold(self, spark):
        rows = [
            Row(None, "CUST1", "PROD1", datetime.date(2025, 1, 1),
                1, Decimal("1.00"), Decimal("1.00"), "retail"),
            Row(None, "CUST2", "PROD2", datetime.date(2025, 1, 2),
                1, Decimal("1.00"), Decimal("1.00"), "retail"),
            good_row("TXN003"),
        ]
        df      = make_df(spark, rows)
        results = check_null_rates(df, "RAW", ["transaction_id"], max_null_pct=0.05)
        failed  = [r for r in results if r.status == CheckStatus.FAILED]
        assert len(failed) == 1


# ─────────────────────────────────────────────────────────────
# check_numeric_ranges
# ─────────────────────────────────────────────────────────────

class TestCheckNumericRanges:
    def test_passes_within_range(self, spark):
        df      = make_df(spark, [good_row(qty=5)])
        results = check_numeric_ranges(df, "RAW", {"quantity": {"min": 1, "max": 100}})
        assert all(r.status == CheckStatus.PASSED for r in results)

    def test_warns_on_out_of_range(self, spark):
        rows = [
            Row("TXN001", "CUST1", "PROD1", datetime.date(2025, 1, 1),
                -1, Decimal("9.99"), Decimal("9.99"), "retail"),  # negative qty
        ]
        df      = make_df(spark, rows)
        results = check_numeric_ranges(df, "RAW", {"quantity": {"min": 1, "max": 10000}})
        assert any(r.status == CheckStatus.WARNING for r in results)


# ─────────────────────────────────────────────────────────────
# check_duplicate_keys
# ─────────────────────────────────────────────────────────────

class TestCheckDuplicateKeys:
    def test_passes_with_unique_keys(self, spark):
        df     = make_df(spark, [good_row("TXN001"), good_row("TXN002")])
        result = check_duplicate_keys(df, "RAW", "transaction_id")
        assert result.status == CheckStatus.PASSED

    def test_fails_with_duplicate_keys(self, spark):
        df     = make_df(spark, [good_row("TXN001"), good_row("TXN001")])
        result = check_duplicate_keys(df, "RAW", "transaction_id")
        assert result.status == CheckStatus.FAILED


# ─────────────────────────────────────────────────────────────
# check_customer_segments
# ─────────────────────────────────────────────────────────────

class TestCheckCustomerSegments:
    def test_passes_for_known_segments(self, spark):
        df     = make_df(spark, [good_row(segment="retail"), good_row("TXN002", segment="wholesale")])
        result = check_customer_segments(df, "RAW")
        assert result.status == CheckStatus.PASSED

    def test_warns_for_unknown_segment(self, spark):
        rows = [
            Row("TXN001", "CUST1", "PROD1", datetime.date(2025, 1, 1),
                1, Decimal("1.00"), Decimal("1.00"), "vip_unknown")
        ]
        df     = make_df(spark, rows)
        result = check_customer_segments(df, "RAW")
        assert result.status == CheckStatus.WARNING
        assert "vip_unknown" in result.message


# ─────────────────────────────────────────────────────────────
# check_schema_drift
# ─────────────────────────────────────────────────────────────

class TestCheckSchemaDrift:
    def test_passes_with_matching_schema(self, spark):
        df     = make_df(spark, [good_row()])
        result = check_schema_drift(df, "RAW",
                                    baseline_columns=list(SIMPLE_SCHEMA.fieldNames()),
                                    drift_threshold=0.10)
        assert result.status == CheckStatus.PASSED

    def test_fails_when_drift_exceeds_threshold(self, spark):
        # Baseline has many columns not in the tiny schema
        baseline = list(SIMPLE_SCHEMA.fieldNames()) + [f"col_{i}" for i in range(20)]
        df       = make_df(spark, [good_row()])
        result   = check_schema_drift(df, "RAW",
                                      baseline_columns=baseline,
                                      drift_threshold=0.10)
        assert result.status == CheckStatus.FAILED

    def test_passes_without_baseline(self, spark):
        df     = make_df(spark, [good_row()])
        result = check_schema_drift(df, "RAW", baseline_columns=None)
        assert result.status == CheckStatus.PASSED


# ─────────────────────────────────────────────────────────────
# ValidationReport
# ─────────────────────────────────────────────────────────────

class TestValidationReport:
    def test_passed_when_no_failures(self, spark):
        df     = make_df(spark, [good_row()])
        report = validate_raw(df, {
            "required_columns": ["transaction_id"],
            "max_null_percentage": 0.05,
            "numeric_range_checks": {},
            "schema_drift_threshold": 0.10,
        })
        assert report.passed

    def test_not_passed_when_empty(self, spark):
        df     = make_df(spark, [])
        report = validate_raw(df, {
            "required_columns": ["transaction_id"],
            "max_null_percentage": 0.05,
            "numeric_range_checks": {},
            "schema_drift_threshold": 0.10,
        })
        assert not report.passed

    def test_summary_counts(self, spark):
        df     = make_df(spark, [good_row()])
        report = validate_raw(df, {
            "required_columns": ["transaction_id"],
            "max_null_percentage": 0.05,
            "numeric_range_checks": {},
            "schema_drift_threshold": 0.10,
        })
        summary = report.summary
        assert isinstance(summary, dict)
        assert "PASSED" in summary
        assert "FAILED" in summary
        assert summary["FAILED"] == 0
