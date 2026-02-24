"""
test_generate_sample_data.py — Tests for the sample data generator.

These tests run without Spark and without a database, making them fast
and suitable for CI environments that don't have heavy dependencies.
"""

import csv
import os
import tempfile

import pytest

from scripts.generate_sample_data import generate, generate_customer_pool, generate_product_pool


class TestGenerateCustomerPool:
    def test_returns_correct_count(self):
        pool = generate_customer_pool(100)
        assert len(pool) == 100

    def test_all_have_required_fields(self):
        pool = generate_customer_pool(10)
        for c in pool:
            assert "customer_id" in c
            assert "segment" in c
            assert c["segment"] in ("retail", "wholesale", "enterprise")

    def test_ids_are_unique(self):
        pool = generate_customer_pool(200)
        ids  = [c["customer_id"] for c in pool]
        assert len(set(ids)) == 200


class TestGenerateProductPool:
    def test_returns_correct_count(self):
        pool = generate_product_pool(50)
        assert len(pool) == 50

    def test_all_have_required_fields(self):
        pool = generate_product_pool(20)
        for p in pool:
            assert "product_id" in p
            assert "category"   in p
            assert "unit_cost"  in p
            assert p["unit_cost"] > 0


class TestGenerate:
    def test_creates_expected_files(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            generate(total_rows=500, num_customers=50, num_products=20,
                     date_range_days=30, seed=0, output_dir=tmpdir)

            assert os.path.exists(os.path.join(tmpdir, "transactions.csv"))
            assert os.path.exists(os.path.join(tmpdir, "dimensions", "customers.csv"))
            assert os.path.exists(os.path.join(tmpdir, "dimensions", "products.csv"))

    def test_transaction_row_count(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            generate(total_rows=200, num_customers=20, num_products=10,
                     date_range_days=30, seed=1, output_dir=tmpdir)

            with open(os.path.join(tmpdir, "transactions.csv")) as fh:
                reader = csv.DictReader(fh)
                rows   = list(reader)
            assert len(rows) == 200

    def test_required_transaction_columns_present(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            generate(total_rows=10, num_customers=5, num_products=5,
                     date_range_days=10, seed=2, output_dir=tmpdir)

            with open(os.path.join(tmpdir, "transactions.csv")) as fh:
                reader = csv.DictReader(fh)
                header = reader.fieldnames

            required = [
                "transaction_id", "customer_id", "product_id",
                "transaction_date", "quantity", "unit_price",
                "total_amount", "discount_amount",
            ]
            for col in required:
                assert col in header, f"Missing column: {col}"

    def test_deterministic_with_seed(self):
        with tempfile.TemporaryDirectory() as d1, tempfile.TemporaryDirectory() as d2:
            generate(total_rows=50, num_customers=10, num_products=10,
                     date_range_days=14, seed=99, output_dir=d1)
            generate(total_rows=50, num_customers=10, num_products=10,
                     date_range_days=14, seed=99, output_dir=d2)

            with open(os.path.join(d1, "transactions.csv")) as f1, \
                 open(os.path.join(d2, "transactions.csv")) as f2:
                assert f1.read() == f2.read()

    def test_total_amount_non_negative(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            generate(total_rows=100, num_customers=10, num_products=10,
                     date_range_days=30, seed=3, output_dir=tmpdir)

            with open(os.path.join(tmpdir, "transactions.csv")) as fh:
                for row in csv.DictReader(fh):
                    assert float(row["total_amount"]) >= 0, (
                        f"Negative total_amount in row: {row}"
                    )
