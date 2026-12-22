"""Runs the gold logic on the real files and compares it with the plain-Python reference."""
import json
from pathlib import Path

import merge_gold
import pytest
import reference
from pyspark.sql import SparkSession, functions as F

LINE = "order_id string, line_number long, product_id string, quantity long, unit_price double, discount_pct double, batch string"
ORDER = ("order_id string, order_date date, customer_id string, store_id string, channel string, "
         "payment_method string, order_status string, shipping_fee double, batch string")


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
         .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def frames(spark, batch):
    orders = [(r["order_id"], reference.parse_date(r["order_date"]), r["customer_id"], r["store_id"], r["channel"].title(),
               r["payment_method"], r["order_status"], float(r["shipping_fee"]), batch) for r in reference.read(batch, "orders")]
    lines = {(r["order_id"], r["line_number"]): (
        r["order_id"], int(r["line_number"]), r["product_id"], int(r["quantity"]), float(r["unit_price"]),
        float(r["discount_pct"] or 0), batch) for r in reference.read(batch, "order_lines") if int(r["quantity"]) > 0}
    products = [(r["product_id"], float(reference.money(r["unit_cost"]))) for r in reference.read(batch, "products")]
    customers = [(r["customer_id"],) for r in reference.read(batch, "customers")]
    return (spark.createDataFrame(orders, ORDER), spark.createDataFrame(list(lines.values()), LINE),
            spark.createDataFrame(products, "product_id string, unit_cost double"),
            spark.createDataFrame(customers, "customer_id string"))


@pytest.fixture(scope="module")
def history(spark):
    orders, lines, products, customers = frames(spark, "2023-2025-history")
    return orders, merge_gold.build_fact(orders, lines, products, customers).cache()


def test_history_matches_the_reference_to_the_penny(history):
    rows = (history[1].groupBy(F.year("order_date").alias("y")).agg(
        F.countDistinct("order_id").alias("orders"), F.count("*").alias("lines"),
        F.sum("net_sales").alias("net_sales"), F.sum("gross_profit").alias("gross_profit")).collect())
    got = {str(r.y): {"orders": r.orders, "lines": r.lines, "net_sales": str(r.net_sales), "gross_profit": str(r.gross_profit)} for r in rows}
    assert got == reference.totals(["2023-2025-history"])


def test_history_passes_the_gate(history):
    assert merge_gold.quality_problems(*history) == []


def test_gate_reports_unreadable_dates_and_unknown_customers(history):
    orders, fact = history
    problems = merge_gold.quality_problems(orders.withColumn("order_date", F.lit(None).cast("date")),
                                           fact.withColumn("customer_is_known", F.lit(False)))
    assert "no known format" in problems[0] and "unknown customer" in problems[1]


def test_gate_rejects_an_empty_batch(history):
    orders, fact = history
    assert merge_gold.quality_problems(orders.limit(0), fact.limit(0)) == ["no orders in this batch"]


def test_expected_totals_file_is_current():
    stored = json.loads((Path(__file__).parent / "expected_totals.json").read_text())
    assert stored == reference.totals()
