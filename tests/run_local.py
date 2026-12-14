"""Runs the notebooks on a laptop with local Spark, then checks the results.

Tables are stored as Parquet and MERGE is replaced by an equivalent stand-in, so this
tests the pipeline logic, not Delta Lake itself (run the notebooks on Databricks for that).

pip install pyspark==3.5.3 delta-spark==3.2.1   (needs Java 17+)
python tests/run_local.py            # add --report to redraw the images in docs/
"""
import csv
import os
import shutil
import sys
import tempfile
from collections import defaultdict
from pathlib import Path

from pyspark.sql import SparkSession

REPO = Path(__file__).resolve().parent.parent
WORK = Path(tempfile.mkdtemp())

spark = (SparkSession.builder.master("local[2]").appName("fmcg-test")
         .config("spark.sql.warehouse.dir", str(WORK / "warehouse"))
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.ansi.enabled", "true")      # Databricks serverless has this on
         .config("spark.ui.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def fake_upsert(df, table, keys):
    """Same result as MERGE ... UPDATE ALL / INSERT ALL, built from plain DataFrame operations."""
    assert df.groupBy(*keys).count().where("count > 1").count() == 0, f"duplicate merge keys for {table}"
    if not spark.catalog.tableExists(table):
        df.write.format("parquet").saveAsTable(table)
        return
    kept = spark.table(table).join(df.select(*keys), keys, "left_anti")
    staging = table + "_staging"
    kept.unionByName(df).write.format("parquet").mode("overwrite").saveAsTable(staging)
    spark.table(staging).write.format("parquet").mode("overwrite").saveAsTable(table)
    spark.sql(f"DROP TABLE {staging}")


class Widgets:
    values = {"catalog": "spark_catalog", "data_root": str(WORK / "raw")}

    def text(self, name, default):
        self.values.setdefault(name, default)

    def get(self, name):
        return self.values[name]


class Notebook:
    def exit(self, message):
        raise SystemExit(message)


class DBUtils:
    widgets = Widgets()
    notebook = Notebook()


def run(path):
    print("running", path)
    ns = {"spark": spark, "dbutils": DBUtils()}
    folder, name = path.split("/")
    os.chdir(REPO / "notebooks" / folder)
    exec(compile(Path("../1_setup/utilities.py").read_text(), "utilities", "exec"), ns)
    ns.update(TABLE_FORMAT="parquet", upsert=fake_upsert)
    try:
        exec(compile(Path(f"{name}.py").read_text(), name, "exec"), ns)
    except SystemExit as stop:
        print(" ", stop)


TABLES = ("bronze.orders", "silver.orders", "silver.orders_rejected", "gold.fact_orders")


def run_sql(path):
    """Runs a SQL notebook cell by cell. QUALIFY is Databricks SQL, so it is rewritten for local Spark."""
    print("running", path)
    source = (REPO / "notebooks" / f"{path}.sql").read_text().replace("fmcg.", "spark_catalog.")
    for cell in source.split("-- COMMAND ----------"):
        sql = "\n".join(l for l in cell.splitlines() if not l.startswith("--")).strip().rstrip(";")
        if not sql:
            continue
        if "QUALIFY" in sql:
            sql, condition = sql.split("QUALIFY")
            head, main = sql.split(")\nSELECT", 1)
            sql = f"{head})\nSELECT * FROM (SELECT{main}) WHERE {condition}"
        result = spark.sql(sql)
        if result.columns:
            assert result.count() > 0, f"query returned nothing:\n{sql}"



def total(table, where="1=1"):
    return spark.sql(f"SELECT SUM(sold_quantity) FROM spark_catalog.gold.{table} WHERE {where}").first()[0]


def count(table):
    return spark.table(table).count()


def check_totals():
    child = total("sb_fact_orders")
    merged = total("fact_orders", "customer_code LIKE '7891%'")
    assert child == merged, f"monthly totals drifted: {child} != {merged}"


DIMS = "2_dimension_data_processing"
FACTS = "3_fact_data_processing"
for nb in ("1_setup/1_setup_catalog", "1_setup/2_dim_date_table_creation",
           f"{DIMS}/1_customer_data_processing", f"{DIMS}/2_products_data_processing",
           f"{DIMS}/3_pricing_data_processing", f"{FACTS}/1_full_load_fact"):
    run(nb)
run_sql("4_analytics/1_denormalised_views")
check_totals()
assert total("fact_orders", "date = '2025-12-01'") is None
assert count("spark_catalog.gold.dim_customers") == 32
assert count("spark_catalog.gold.dim_products") == 32
assert spark.table("spark_catalog.silver.customers").where("city IS NULL").count() == 0
after_full = {t: count(f"spark_catalog.{t}") for t in TABLES}
units_full = total("sb_fact_orders")

run(f"{FACTS}/2_incremental_load_fact")
check_totals()
run_sql("4_analytics/2_analytical_queries")
assert total("fact_orders", "date = '2025-12-01'") > 0
after_incremental = {t: count(f"spark_catalog.{t}") for t in TABLES}
units_incremental = total("sb_fact_orders")

# Rerunning with no new files, and re-delivering an old file, must change nothing.
before = (total("fact_orders"), count("spark_catalog.silver.orders"))
run(f"{FACTS}/2_incremental_load_fact")
raw = WORK / "raw/child/orders"
shutil.copy(raw / "processed/orders_2025_12_01.csv", raw / "landing/orders_2025_12_01.csv")
run(f"{FACTS}/2_incremental_load_fact")
assert before == (total("fact_orders"), count("spark_catalog.silver.orders")), "rerun changed totals"

# Independent check: recompute the valid quantity from the CSVs in plain Python.
products = list(csv.DictReader(open(REPO / "data/child/products.csv")))
known = {p["product_id"] for p in products if p["product_id"].isdigit()}
seen, expected = set(), 0
for path in (REPO / "data/child/orders").rglob("*.csv"):
    for r in csv.DictReader(open(path)):
        key = (r["order_id"], r["product_id"])
        if key not in seen and r["customer_id"].isdigit() and r["order_qty"] and r["product_id"] in known:
            expected += int(r["order_qty"])
        seen.add(key)
assert total("sb_fact_orders") == expected, f"{total('sb_fact_orders')} != {expected}"

assert spark.sql("SELECT COUNT(*) FROM spark_catalog.gold.vw_fact_orders_enriched WHERE total_amount_inr IS NULL "
                 "OR customer IS NULL OR product IS NULL").first()[0] == 0

print("\nRows:", {t: count(f"spark_catalog.{t}") for t in TABLES})
spark.table("spark_catalog.silver.orders_rejected").groupBy("reject_reason").count().show()
print("Child units:", expected)
print("ALL CHECKS PASSED")

# ---------------- images for the README ----------------
if "--report" in sys.argv:
    from report import build_report
    build_report(spark, after_full, after_incremental, units_full, units_incremental)
