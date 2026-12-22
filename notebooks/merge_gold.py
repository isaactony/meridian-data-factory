"""Merges one cleaned batch into the gold tables, behind a quality gate.

Runs as the notebook nb_merge_gold, the last activity of pl_load_batch. The order matters:
  1. read the clean_* tables and keep only the rows of this batch
  2. check them, and stop before touching gold if a check fails
  3. merge the dimensions and the fact, so a rerun changes nothing
  4. write the batch to etl_batches, which is how pl_daily_load knows it is done
"""
from pyspark.sql import DataFrame, functions as F

MAX_ORPHAN_PCT = 5.0
KEYS = {"customers": "customer_id", "products": "product_id", "stores": "store_id"}


def build_fact(orders: DataFrame, lines: DataFrame, products: DataFrame, customers: DataFrame) -> DataFrame:
    """One row per order line. Cancelled orders and orders without a readable date are left out."""
    money = "decimal(14,2)"
    price = F.col("unit_price").cast("decimal(10,2)")
    discount = F.col("discount_pct").cast("decimal(4,2)")
    sellable = orders.where("order_status <> 'Cancelled' AND order_date IS NOT NULL")
    known = customers.select("customer_id").distinct().withColumn("is_known", F.lit(True))
    return (
        lines.drop("batch").join(sellable, "order_id")
        .join(products.select("product_id", F.col("unit_cost").cast("decimal(10,2)").alias("unit_cost")), "product_id", "left")
        .join(known, "customer_id", "left")
        .withColumn("gross_sales", (F.col("quantity") * price).cast(money))
        .withColumn("discount_amount", F.round(F.col("gross_sales") * discount, 2).cast(money))
        .withColumn("net_sales", (F.col("gross_sales") - F.col("discount_amount")).cast(money))
        .withColumn("gross_profit", (F.col("net_sales") - F.col("quantity") * F.col("unit_cost")).cast(money))
        .select("order_id", "line_number", "order_date", "customer_id",
                F.coalesce("is_known", F.lit(False)).alias("customer_is_known"),
                "product_id", "store_id", "channel", "payment_method", "order_status", "quantity",
                price.alias("unit_price"), discount.alias("discount_pct"),
                "gross_sales", "discount_amount", "net_sales", "gross_profit", "batch"))


def quality_problems(orders: DataFrame, fact: DataFrame) -> list:
    """Returns the reasons this batch must not reach gold. An empty list means it is good."""
    problems = []
    total = orders.count()
    if total == 0:
        return ["no orders in this batch"]
    undated = orders.where("order_date IS NULL").count()
    if undated:
        problems.append(f"{undated} orders have a date that no known format matches")
    rows = fact.count()
    if rows == 0:
        problems.append("no sellable order lines in this batch")
    else:
        orphans = 100.0 * fact.where("NOT customer_is_known").count() / rows
        if orphans > MAX_ORPHAN_PCT:
            problems.append(f"{orphans:.1f}% of lines point at an unknown customer, the limit is {MAX_ORPHAN_PCT}%")
        uncosted = fact.where("gross_profit IS NULL").count()
        if uncosted:
            problems.append(f"{uncosted} lines have a product with no cost")
    return problems


def merge(spark, df: DataFrame, table: str, keys: list) -> None:
    if not spark.catalog.tableExists(table):
        df.write.format("delta").saveAsTable(table)
        return
    df.createOrReplaceTempView("incoming")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    spark.sql(f"MERGE INTO {table} t USING incoming s ON {on} WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")


def run(spark, batch: str, run_id: str) -> dict:
    clean = {n: spark.table(f"clean_{n}").where(F.col("batch") == batch)
             for n in ("customers", "products", "stores", "orders", "order_lines")}
    # the cost and customer lookups use this batch first, then what gold already holds
    lookup = {}
    for name in ("customers", "products"):
        gold, key = f"dim_{name[:-1]}", KEYS[name]
        new = clean[name]
        lookup[name] = new if not spark.catalog.tableExists(gold) else new.unionByName(
            spark.table(gold).join(new.select(key), key, "left_anti").select(new.columns))
    fact = build_fact(clean["orders"], clean["order_lines"], lookup["products"], lookup["customers"]).cache()

    problems = quality_problems(clean["orders"], fact)
    if problems:
        raise ValueError(f"Batch {batch} failed the quality gate: " + ". ".join(problems))

    for name, key in KEYS.items():
        merge(spark, clean[name], f"dim_{name[:-1]}", [key])
    merge(spark, fact, "fact_sales", ["order_id", "line_number"])

    # daily files also carry status changes for older orders, which come without lines
    clean["orders"].select("order_id", "order_status").createOrReplaceTempView("statuses")
    spark.sql("""MERGE INTO fact_sales t USING statuses s ON t.order_id = s.order_id
                 WHEN MATCHED AND s.order_status = 'Cancelled' THEN DELETE
                 WHEN MATCHED AND s.order_status <> t.order_status THEN UPDATE SET order_status = s.order_status""")

    summary = {"batch": batch, "run_id": run_id, "orders": clean["orders"].count(), "fact_rows": fact.count(),
               "net_sales": str(fact.agg(F.sum("net_sales")).first()[0])}
    log = spark.createDataFrame([summary]).select(
        "batch", "run_id", F.col("orders").cast("long"), F.col("fact_rows").cast("long"),
        F.col("net_sales").cast("decimal(18,2)"), F.current_timestamp().alias("loaded_at"))
    merge(spark, log, "etl_batches", ["batch"])
    return summary
