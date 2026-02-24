"""
conftest.py — Shared pytest fixtures for the Cascade pipeline test suite.

A single SparkSession is created once per test session (session scope) to
avoid the 10+ second startup cost on every test module.
"""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Lightweight local SparkSession shared across all tests."""
    session = (
        SparkSession.builder
        .appName("CascadeTestSuite")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.memory", "1g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
