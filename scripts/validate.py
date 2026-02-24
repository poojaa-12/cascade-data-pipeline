"""
validate.py — Automated data quality checks for the Cascade pipeline.

Checks run at two stages:
  - RAW: Immediately after extraction, before any transformation.
  - PROCESSED: After transformation, before loading to PostgreSQL.

Each check emits a ValidationResult. The pipeline aborts if any FAILED results
are present; WARNING results are logged but don't block execution.

This module is the "garbage in, garbage out" firewall — catching schema
inconsistencies, data drift, and corrupt rows before they reach the warehouse.
"""

import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)


class CheckStatus(str, Enum):
    PASSED = "PASSED"
    FAILED = "FAILED"
    WARNING = "WARNING"


@dataclass
class ValidationResult:
    check_name: str
    stage: str              # RAW or PROCESSED
    status: CheckStatus
    metric_value: Optional[float] = None
    threshold: Optional[float] = None
    message: str = ""

    def __str__(self) -> str:
        return (
            f"[{self.status.value}] {self.stage}/{self.check_name}: {self.message}"
            + (f" (value={self.metric_value:.4f}, threshold={self.threshold})"
               if self.metric_value is not None else "")
        )


@dataclass
class ValidationReport:
    stage: str
    results: List[ValidationResult] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not any(r.status == CheckStatus.FAILED for r in self.results)

    @property
    def summary(self) -> Dict[str, int]:
        counts: Dict[str, int] = {s.value: 0 for s in CheckStatus}
        for r in self.results:
            counts[r.status.value] += 1
        return counts

    def log(self) -> None:
        for result in self.results:
            log_fn = {
                CheckStatus.PASSED:  logger.info,
                CheckStatus.WARNING: logger.warning,
                CheckStatus.FAILED:  logger.error,
            }[result.status]
            log_fn(str(result))

        summary = self.summary
        logger.info(
            "Validation summary [%s]: %d passed, %d warnings, %d failed",
            self.stage,
            summary["PASSED"],
            summary["WARNING"],
            summary["FAILED"],
        )


# ─────────────────────────────────────────────────────────────
# Individual check functions
# ─────────────────────────────────────────────────────────────

def check_not_empty(df: DataFrame, stage: str) -> ValidationResult:
    """Fail if the DataFrame contains zero rows."""
    count = df.count()
    if count == 0:
        return ValidationResult(
            check_name="not_empty",
            stage=stage,
            status=CheckStatus.FAILED,
            metric_value=0,
            message="DataFrame is empty — no records to process",
        )
    return ValidationResult(
        check_name="not_empty",
        stage=stage,
        status=CheckStatus.PASSED,
        metric_value=float(count),
        message=f"{count:,} records present",
    )


def check_required_columns(
    df: DataFrame,
    stage: str,
    required: List[str],
) -> ValidationResult:
    """Fail if any required column is missing from the schema."""
    missing = [c for c in required if c not in df.columns]
    if missing:
        return ValidationResult(
            check_name="required_columns",
            stage=stage,
            status=CheckStatus.FAILED,
            message=f"Missing required columns: {missing}",
        )
    return ValidationResult(
        check_name="required_columns",
        stage=stage,
        status=CheckStatus.PASSED,
        message=f"All {len(required)} required columns present",
    )


def check_null_rates(
    df: DataFrame,
    stage: str,
    required_columns: List[str],
    max_null_pct: float = 0.05,
) -> List[ValidationResult]:
    """Fail if the null rate in any required column exceeds *max_null_pct*."""
    total = df.count()
    if total == 0:
        return []

    results = []
    for col_name in required_columns:
        if col_name not in df.columns:
            continue
        null_count = df.filter(F.col(col_name).isNull()).count()
        null_pct = null_count / total

        if null_pct > max_null_pct:
            status = CheckStatus.FAILED
            msg = f"{null_pct:.1%} null in '{col_name}' (exceeds {max_null_pct:.0%} threshold)"
        elif null_pct > max_null_pct * 0.5:
            status = CheckStatus.WARNING
            msg = f"{null_pct:.1%} null in '{col_name}' (approaching threshold)"
        else:
            status = CheckStatus.PASSED
            msg = f"{null_pct:.1%} null in '{col_name}' — within tolerance"

        results.append(ValidationResult(
            check_name=f"null_rate_{col_name}",
            stage=stage,
            status=status,
            metric_value=null_pct,
            threshold=max_null_pct,
            message=msg,
        ))

    return results


def check_numeric_ranges(
    df: DataFrame,
    stage: str,
    range_checks: Dict[str, Dict[str, float]],
) -> List[ValidationResult]:
    """Warn if values in numeric columns fall outside expected bounds.

    range_checks format: {"column": {"min": x, "max": y}}
    Out-of-range rows are flagged as WARNING (they may be legitimate outliers).
    """
    total = df.count()
    if total == 0:
        return []

    results = []
    for col_name, bounds in range_checks.items():
        if col_name not in df.columns:
            continue

        col_min = bounds.get("min")
        col_max = bounds.get("max")

        violations = df.filter(
            (col_min is not None and F.col(col_name) < col_min) |
            (col_max is not None and F.col(col_name) > col_max)
        ).count()

        violation_pct = violations / total

        status = CheckStatus.WARNING if violations > 0 else CheckStatus.PASSED
        msg = (
            f"{violations:,} rows ({violation_pct:.2%}) outside [{col_min}, {col_max}] "
            f"for '{col_name}'"
            if violations > 0
            else f"All values in '{col_name}' within [{col_min}, {col_max}]"
        )

        results.append(ValidationResult(
            check_name=f"range_{col_name}",
            stage=stage,
            status=status,
            metric_value=violation_pct,
            message=msg,
        ))

    return results


def check_duplicate_keys(
    df: DataFrame,
    stage: str,
    key_column: str = "transaction_id",
) -> ValidationResult:
    """Fail if the primary key column contains duplicates."""
    total = df.count()
    distinct = df.select(key_column).distinct().count()
    duplicates = total - distinct

    if duplicates > 0:
        return ValidationResult(
            check_name="duplicate_keys",
            stage=stage,
            status=CheckStatus.FAILED,
            metric_value=float(duplicates),
            message=f"{duplicates:,} duplicate '{key_column}' values detected",
        )
    return ValidationResult(
        check_name="duplicate_keys",
        stage=stage,
        status=CheckStatus.PASSED,
        message=f"No duplicate '{key_column}' values",
    )


def check_customer_segments(
    df: DataFrame,
    stage: str,
    valid_segments: tuple = ("retail", "wholesale", "enterprise"),
) -> ValidationResult:
    """Warn if unknown customer segments appear in the data.

    Unknown segments often indicate upstream schema drift.
    """
    if "customer_segment" not in df.columns:
        return ValidationResult(
            check_name="customer_segments",
            stage=stage,
            status=CheckStatus.WARNING,
            message="Column 'customer_segment' not present — skipping check",
        )

    invalid = (
        df.filter(
            F.col("customer_segment").isNotNull() &
            ~F.col("customer_segment").isin(*valid_segments)
        )
        .select("customer_segment")
        .distinct()
        .collect()
    )

    if invalid:
        unknown_vals = [row["customer_segment"] for row in invalid]
        return ValidationResult(
            check_name="customer_segments",
            stage=stage,
            status=CheckStatus.WARNING,
            message=f"Unknown segment values: {unknown_vals}",
        )
    return ValidationResult(
        check_name="customer_segments",
        stage=stage,
        status=CheckStatus.PASSED,
        message="All segment values within known set",
    )


def check_partition_balance(
    df: DataFrame,
    stage: str,
    min_records_per_partition: int = 100,
) -> ValidationResult:
    """Warn if any Spark partition has fewer than *min_records_per_partition* rows.

    Very small partitions indicate poor partitioning strategy or data skew.
    """
    partition_sizes = df.rdd.mapPartitions(lambda it: [sum(1 for _ in it)]).collect()
    undersized = [s for s in partition_sizes if s < min_records_per_partition]

    if undersized:
        return ValidationResult(
            check_name="partition_balance",
            stage=stage,
            status=CheckStatus.WARNING,
            metric_value=float(min(partition_sizes)),
            threshold=float(min_records_per_partition),
            message=(
                f"{len(undersized)} of {len(partition_sizes)} partitions have "
                f"<{min_records_per_partition} records (min={min(partition_sizes)})"
            ),
        )
    return ValidationResult(
        check_name="partition_balance",
        stage=stage,
        status=CheckStatus.PASSED,
        message=f"All {len(partition_sizes)} partitions meet minimum size",
    )


def check_schema_drift(
    df: DataFrame,
    stage: str,
    baseline_columns: Optional[List[str]] = None,
    drift_threshold: float = 0.10,
) -> ValidationResult:
    """Detect column-count drift relative to a known-good baseline schema.

    A drift of >10% in column presence suggests an upstream schema change.
    """
    if baseline_columns is None:
        return ValidationResult(
            check_name="schema_drift",
            stage=stage,
            status=CheckStatus.PASSED,
            message="No baseline schema provided — drift check skipped",
        )

    current_cols = set(df.columns)
    baseline_set = set(baseline_columns)

    added   = current_cols - baseline_set
    removed = baseline_set - current_cols
    drift   = (len(added) + len(removed)) / max(len(baseline_set), 1)

    if drift > drift_threshold:
        return ValidationResult(
            check_name="schema_drift",
            stage=stage,
            status=CheckStatus.FAILED,
            metric_value=drift,
            threshold=drift_threshold,
            message=(
                f"Schema drift {drift:.1%} exceeds threshold. "
                f"Added: {list(added)}, Removed: {list(removed)}"
            ),
        )
    if drift > 0:
        return ValidationResult(
            check_name="schema_drift",
            stage=stage,
            status=CheckStatus.WARNING,
            metric_value=drift,
            threshold=drift_threshold,
            message=f"Minor schema drift {drift:.1%}. Added: {list(added)}, Removed: {list(removed)}",
        )
    return ValidationResult(
        check_name="schema_drift",
        stage=stage,
        status=CheckStatus.PASSED,
        message="No schema drift detected",
    )


# ─────────────────────────────────────────────────────────────
# Public entry points
# ─────────────────────────────────────────────────────────────

def validate_raw(
    df: DataFrame,
    config: dict,
) -> ValidationReport:
    """Run all raw-stage validation checks.

    Args:
        df: Raw Spark DataFrame (post-extraction, pre-transformation).
        config: The 'validation' section of pipeline_config.yaml.

    Returns:
        ValidationReport — inspect .passed to decide whether to continue.
    """
    report = ValidationReport(stage="RAW")

    required_cols   = config.get("required_columns", [])
    max_null_pct    = config.get("max_null_percentage", 0.05)
    range_checks    = config.get("numeric_range_checks", {})
    drift_threshold = config.get("schema_drift_threshold", 0.10)

    report.results.append(check_not_empty(df, "RAW"))
    report.results.append(check_required_columns(df, "RAW", required_cols))
    report.results.extend(check_null_rates(df, "RAW", required_cols, max_null_pct))
    report.results.extend(check_numeric_ranges(df, "RAW", range_checks))
    report.results.append(check_duplicate_keys(df, "RAW"))
    report.results.append(check_customer_segments(df, "RAW"))
    report.results.append(check_schema_drift(df, "RAW",
                                              baseline_columns=required_cols,
                                              drift_threshold=drift_threshold))

    report.log()
    return report


def validate_processed(
    df: DataFrame,
    config: dict,
) -> ValidationReport:
    """Run post-transformation validation checks.

    Verifies that transformation didn't introduce issues and
    that partitioning is balanced before the expensive load stage.
    """
    report = ValidationReport(stage="PROCESSED")

    required_cols = config.get("required_columns", [])
    max_null_pct  = config.get("max_null_percentage", 0.05)
    min_per_part  = config.get("min_records_per_partition", 100)
    range_checks  = config.get("numeric_range_checks", {})

    report.results.append(check_not_empty(df, "PROCESSED"))
    report.results.append(check_required_columns(df, "PROCESSED", required_cols))
    report.results.extend(check_null_rates(df, "PROCESSED", required_cols, max_null_pct))
    report.results.extend(check_numeric_ranges(df, "PROCESSED", range_checks))
    report.results.append(check_duplicate_keys(df, "PROCESSED"))
    report.results.append(check_partition_balance(df, "PROCESSED", min_per_part))

    report.log()
    return report
