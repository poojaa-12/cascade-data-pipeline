"""
generate_sample_data.py — Realistic retail sample data generator.

Generates CSV files in data/raw/ that match the pipeline's expected schema.
Produces 6 months of daily transactions across multiple customer segments,
regions, and product categories — suitable for demonstrating and testing
the full pipeline without real data.

Usage:
    python scripts/generate_sample_data.py
    python scripts/generate_sample_data.py --rows 500000 --seed 42
"""

import argparse
import csv
import os
import random
import uuid
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path


# ─────────────────────────────────────────────────────────────
# Configuration constants
# ─────────────────────────────────────────────────────────────

SEGMENTS = ["retail", "wholesale", "enterprise"]
REGIONS  = ["NORTH_EAST", "SOUTH_EAST", "MIDWEST", "WEST", "SOUTH_WEST"]

CATEGORIES = {
    "Electronics":  ["Smartphones", "Laptops", "Tablets", "Accessories"],
    "Clothing":     ["Shirts", "Pants", "Outerwear", "Footwear"],
    "Food":         ["Beverages", "Snacks", "Dairy", "Produce"],
    "Home":         ["Furniture", "Appliances", "Decor", "Kitchen"],
    "Sports":       ["Equipment", "Apparel", "Footwear", "Supplements"],
}

BRANDS = [
    "AlphaGoods", "BetaCo", "GammaLine", "DeltaBrand",
    "OmegaProducts", "ZetaSeries", "EtaWorks", "ThetaCorp",
]

STORES = [f"STR{i:04d}" for i in range(1, 51)]   # 50 stores

# Price ranges by category (min, max in USD)
PRICE_RANGES = {
    "Electronics": (29.99,  1999.99),
    "Clothing":    (9.99,   299.99),
    "Food":        (0.99,   49.99),
    "Home":        (19.99,  1499.99),
    "Sports":      (14.99,  499.99),
}

# Wholesale and enterprise customers get volume discounts
SEGMENT_DISCOUNT = {
    "retail":      (0.00, 0.10),
    "wholesale":   (0.10, 0.25),
    "enterprise":  (0.20, 0.40),
}


# ─────────────────────────────────────────────────────────────
# ID pools (pre-generated for referential consistency)
# ─────────────────────────────────────────────────────────────

def generate_customer_pool(n: int) -> list:
    pool = []
    for _ in range(n):
        pool.append({
            "customer_id": f"CUST{uuid.uuid4().hex[:8].upper()}",
            "segment":     random.choice(SEGMENTS),
            "region":      random.choice(REGIONS),
            "country":     "USA",
        })
    return pool


def generate_product_pool(n: int) -> list:
    pool = []
    for _ in range(n):
        category    = random.choice(list(CATEGORIES.keys()))
        subcategory = random.choice(CATEGORIES[category])
        pmin, pmax  = PRICE_RANGES[category]
        unit_cost   = round(random.uniform(pmin * 0.4, pmax * 0.6), 2)
        pool.append({
            "product_id":  f"PROD{uuid.uuid4().hex[:8].upper()}",
            "category":    category,
            "subcategory": subcategory,
            "brand":       random.choice(BRANDS),
            "unit_cost":   unit_cost,
        })
    return pool


# ─────────────────────────────────────────────────────────────
# Transaction row generator
# ─────────────────────────────────────────────────────────────

def generate_transaction(customer: dict, product: dict, txn_date: date) -> dict:
    pmin, pmax   = PRICE_RANGES[product["category"]]
    unit_price   = round(random.uniform(pmin, pmax), 2)

    # Wholesale/enterprise buy in larger quantities
    qty_ranges = {"retail": (1, 5), "wholesale": (5, 50), "enterprise": (20, 200)}
    qty_min, qty_max = qty_ranges[customer["segment"]]
    quantity = random.randint(qty_min, qty_max)

    total_before_discount = round(unit_price * quantity, 2)

    disc_min, disc_max = SEGMENT_DISCOUNT[customer["segment"]]
    discount_rate   = round(random.uniform(disc_min, disc_max), 4)
    discount_amount = round(total_before_discount * discount_rate, 2)
    total_amount    = round(total_before_discount - discount_amount, 2)

    return {
        "transaction_id":   f"TXN{uuid.uuid4().hex[:12].upper()}",
        "customer_id":      customer["customer_id"],
        "product_id":       product["product_id"],
        "transaction_date": txn_date.isoformat(),
        "quantity":         quantity,
        "unit_price":       unit_price,
        "total_amount":     total_amount,
        "discount_amount":  discount_amount,
        "store_id":         random.choice(STORES),
        "region":           customer["region"],
        "customer_segment": customer["segment"],
        "category":         product["category"],
        "subcategory":      product["subcategory"],
        "brand":            product["brand"],
        "processed_at":     "",
    }


# ─────────────────────────────────────────────────────────────
# Write helpers
# ─────────────────────────────────────────────────────────────

TRANSACTION_FIELDS = [
    "transaction_id", "customer_id", "product_id", "transaction_date",
    "quantity", "unit_price", "total_amount", "discount_amount",
    "store_id", "region", "customer_segment", "category", "subcategory",
    "brand", "processed_at",
]

CUSTOMER_FIELDS = ["customer_id", "segment", "region", "country"]
PRODUCT_FIELDS  = ["product_id", "category", "subcategory", "brand", "unit_cost"]


def write_transactions(rows: list, output_path: str) -> None:
    with open(output_path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=TRANSACTION_FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"  Wrote {len(rows):,} transactions → {output_path}")


def write_dimension(rows: list, fields: list, output_path: str) -> None:
    with open(output_path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    print(f"  Wrote {len(rows):,} rows → {output_path}")


# ─────────────────────────────────────────────────────────────
# Main generator
# ─────────────────────────────────────────────────────────────

def generate(
    total_rows: int = 100_000,
    num_customers: int = 5_000,
    num_products: int = 500,
    date_range_days: int = 180,
    seed: int = 42,
    output_dir: str = "data/raw",
) -> None:
    random.seed(seed)

    raw_dir = Path(output_dir)
    dim_dir = raw_dir / "dimensions"
    raw_dir.mkdir(parents=True, exist_ok=True)
    dim_dir.mkdir(parents=True, exist_ok=True)

    print(f"Generating {total_rows:,} transactions over {date_range_days} days …")

    customers = generate_customer_pool(num_customers)
    products  = generate_product_pool(num_products)

    end_date   = date.today()
    start_date = end_date - timedelta(days=date_range_days)
    date_range = [start_date + timedelta(days=d) for d in range(date_range_days)]

    # Volume weight: more transactions on weekdays
    def date_weight(d: date) -> float:
        return 1.5 if d.weekday() < 5 else 0.6

    weights = [date_weight(d) for d in date_range]
    total_weight = sum(weights)
    norm_weights = [w / total_weight for w in weights]

    rows = []
    for _ in range(total_rows):
        customer = random.choice(customers)
        product  = random.choice(products)
        txn_date = random.choices(date_range, weights=norm_weights, k=1)[0]
        rows.append(generate_transaction(customer, product, txn_date))

    # Sort by date so Spark can prune partitions more efficiently
    rows.sort(key=lambda r: r["transaction_date"])

    write_transactions(rows, str(raw_dir / "transactions.csv"))
    write_dimension(customers, CUSTOMER_FIELDS, str(dim_dir / "customers.csv"))
    write_dimension(products,  PRODUCT_FIELDS,  str(dim_dir / "products.csv"))

    # Quick stats
    total_revenue = sum(r["total_amount"] for r in rows)
    print(f"\nSample data summary:")
    print(f"  Transactions : {total_rows:,}")
    print(f"  Customers    : {num_customers:,}")
    print(f"  Products     : {num_products:,}")
    print(f"  Date range   : {start_date} → {end_date}")
    print(f"  Total revenue: ${total_revenue:,.2f}")
    print(f"\nRun the pipeline:")
    print(f"  python scripts/pipeline.py --input-path {output_dir} --dry-run")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate sample retail data")
    parser.add_argument("--rows",      type=int, default=100_000, help="Total transaction rows")
    parser.add_argument("--customers", type=int, default=5_000,   help="Number of unique customers")
    parser.add_argument("--products",  type=int, default=500,     help="Number of unique products")
    parser.add_argument("--days",      type=int, default=180,     help="Date range in days")
    parser.add_argument("--seed",      type=int, default=42,      help="Random seed")
    parser.add_argument("--output",    default="data/raw",         help="Output directory")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    generate(
        total_rows=args.rows,
        num_customers=args.customers,
        num_products=args.products,
        date_range_days=args.days,
        seed=args.seed,
        output_dir=args.output,
    )
