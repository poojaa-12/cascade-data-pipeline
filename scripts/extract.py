"""
extract.py — Data extraction layer for the Cascade pipeline.

Reads raw retail data from local filesystem, HDFS, or S3 into Spark DataFrames.
Supports CSV, Parquet, and JSON input formats with configurable schema enforcement.
"""

import logging
import os
from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

logger = logging.getLogger(__name__)

# Canonical schema for raw retail transaction files.
# Enforcing schema at read time catches upstream data issues early.
RAW_TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id",   StringType(),              nullable=False),
    StructField("customer_id",      StringType(),              nullable=False),
    StructField("product_id",       StringType(),              nullable=False),
    StructField("transaction_date", DateType(),                nullable=False),
    StructField("quantity",         IntegerType(),             nullable=False),
    StructField("unit_price",       DecimalType(10, 2),        nullable=False),
    StructField("total_amount",     DecimalType(12, 2),        nullable=False),
    StructField("discount_amount",  DecimalType(10, 2),        nullable=True),
    StructField("store_id",         StringType(),              nullable=True),
    StructField("region",           StringType(),              nullable=True),
    StructField("customer_segment", StringType(),              nullable=True),
    StructField("category",         StringType(),              nullable=True),
    StructField("subcategory",      StringType(),              nullable=True),
    StructField("brand",            StringType(),              nullable=True),
    StructField("processed_at",     TimestampType(),           nullable=True),
])


def extract_transactions(
    spark: SparkSession,
    input_path: str,
    fmt: str = "csv",
    enforce_schema: bool = True,
) -> DataFrame:
    """Read raw transaction data from *input_path* into a Spark DataFrame.

    Args:
        spark: Active SparkSession.
        input_path: Directory or file path (local, hdfs://, or s3a://).
        fmt: File format — 'csv', 'parquet', or 'json'.
        enforce_schema: If True, apply RAW_TRANSACTION_SCHEMA; else infer.

    Returns:
        Spark DataFrame with raw transaction rows.

    Raises:
        FileNotFoundError: If *input_path* doesn't exist (local paths only).
        ValueError: If *fmt* is not supported.
    """
    _validate_input_path(input_path)

    schema = RAW_TRANSACTION_SCHEMA if enforce_schema else None

    logger.info("Extracting data from '%s' (format=%s, schema_enforced=%s)",
                input_path, fmt, enforce_schema)

    reader = spark.read

    if fmt == "csv":
        df = (
            reader
            .option("header", "true")
            .option("inferSchema", str(not enforce_schema).lower())
            .option("dateFormat", "yyyy-MM-dd")
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .option("mode", "PERMISSIVE")          # log bad rows, don't abort
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .schema(schema)
            .csv(input_path)
        )
    elif fmt == "parquet":
        df = reader.schema(schema).parquet(input_path) if schema else reader.parquet(input_path)
    elif fmt == "json":
        df = (
            reader
            .option("multiLine", "true")
            .schema(schema)
            .json(input_path)
        )
    else:
        raise ValueError(f"Unsupported format '{fmt}'. Use 'csv', 'parquet', or 'json'.")

    record_count = df.count()
    logger.info("Extracted %d raw records from '%s'", record_count, input_path)
    return df


def extract_dimension_data(
    spark: SparkSession,
    input_path: str,
    dimension: str,
    fmt: str = "csv",
) -> DataFrame:
    """Read a dimension table seed file (customers, products).

    Args:
        spark: Active SparkSession.
        input_path: Base directory containing dimension seed files.
        dimension: One of 'customers' or 'products'.
        fmt: File format.

    Returns:
        Spark DataFrame for the requested dimension.
    """
    dimension_schemas = {
        "customers": StructType([
            StructField("customer_id", StringType(),  nullable=False),
            StructField("segment",     StringType(),  nullable=False),
            StructField("region",      StringType(),  nullable=True),
            StructField("country",     StringType(),  nullable=True),
        ]),
        "products": StructType([
            StructField("product_id",  StringType(),      nullable=False),
            StructField("category",    StringType(),      nullable=False),
            StructField("subcategory", StringType(),      nullable=True),
            StructField("brand",       StringType(),      nullable=True),
            StructField("unit_cost",   DecimalType(10, 2), nullable=True),
        ]),
    }

    if dimension not in dimension_schemas:
        raise ValueError(f"Unknown dimension '{dimension}'. Use 'customers' or 'products'.")

    file_path = os.path.join(input_path, f"{dimension}.{fmt}")
    _validate_input_path(file_path)

    schema = dimension_schemas[dimension]
    logger.info("Extracting dimension '%s' from '%s'", dimension, file_path)

    if fmt == "csv":
        df = spark.read.option("header", "true").schema(schema).csv(file_path)
    elif fmt == "parquet":
        df = spark.read.schema(schema).parquet(file_path)
    else:
        raise ValueError(f"Unsupported format '{fmt}' for dimension files.")

    logger.info("Extracted %d '%s' dimension records", df.count(), dimension)
    return df


def _validate_input_path(path: str) -> None:
    """Raise FileNotFoundError for local paths that don't exist."""
    if path.startswith(("hdfs://", "s3a://", "s3://", "gs://")):
        return  # Remote paths — existence check is left to Spark
    if not Path(path).exists():
        raise FileNotFoundError(f"Input path not found: '{path}'")
