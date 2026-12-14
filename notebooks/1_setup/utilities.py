# Databricks notebook source
# MAGIC %md
# MAGIC # Utilities
# MAGIC Shared settings and helper functions. Every notebook starts with `%run ../1_setup/utilities`.

# COMMAND ----------

import os
import shutil

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## Settings

# COMMAND ----------

dbutils.widgets.text("catalog", "fmcg")
dbutils.widgets.text("data_root", "")

CATALOG = dbutils.widgets.get("catalog")
BRONZE, SILVER, GOLD = f"{CATALOG}.bronze", f"{CATALOG}.silver", f"{CATALOG}.gold"

# Raw files live in a Unity Catalog volume (the video uses Amazon S3 for this step)
DATA_ROOT = dbutils.widgets.get("data_root") or f"/Volumes/{CATALOG}/bronze/raw"
LANDING = f"{DATA_ROOT}/child/orders/landing"
PROCESSED = f"{DATA_ROOT}/child/orders/processed"
TABLE_FORMAT = "delta"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read and write helpers

# COMMAND ----------

def read_csv(path):
    """Bronze keeps every column as text, plus where and when each row came from."""
    return (spark.read.option("header", True).csv(path)
            .select("*", F.col("_metadata.file_name").alias("file_name"))
            .withColumn("read_timestamp", F.current_timestamp()))


def save(df, table):
    df.write.format(TABLE_FORMAT).mode("overwrite").option("overwriteSchema", True).saveAsTable(table)


def upsert(df, table, keys):
    """MERGE: update the rows that already exist and insert the ones that do not."""
    if not spark.catalog.tableExists(table):
        save(df, table)
        return
    condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forName(spark, table).alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())


def parse_date(column):
    """Try each date format found in the source files. The first one that fits wins."""
    text = F.regexp_replace(F.trim(F.col(column)), r"^[A-Za-z]+,\s*", "")  # drop "Tuesday, "
    formats = ["yyyy-MM-dd", "dd/MM/yyyy", "MMMM dd, yyyy"]
    return F.coalesce(*[F.to_date(F.try_to_timestamp(text, F.lit(f))) for f in formats])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Order processing
# MAGIC The full load and the incremental load use the same four steps.

# COMMAND ----------

def orders_to_bronze(files):
    batch = read_csv([f"{LANDING}/{f}" for f in files])
    batch.write.format(TABLE_FORMAT).mode("append").saveAsTable(f"{BRONZE}.orders")  # keep history
    return batch


def orders_to_silver(batch):
    """Validate, deduplicate and attach product_code. Bad rows go to a rejected table."""
    products = (spark.table(f"{SILVER}.products")
                .where("product_id IS NOT NULL")
                .select("product_id", "product_code"))
    valid_customer = F.coalesce(F.col("customer_id").rlike("^[0-9]+$"), F.lit(False))

    checked = (batch
               .dropDuplicates(["order_id", "product_id"])
               .withColumn("order_date", parse_date("order_placement_date"))
               .withColumn("order_qty", F.col("order_qty").cast("int"))
               .join(products, "product_id", "left")
               .withColumn("reject_reason",
                           F.when(F.col("order_date").isNull(), "bad date")
                           .when(~valid_customer, "bad customer id")
                           .when(F.col("order_qty").isNull(), "missing quantity")
                           .when(F.col("product_code").isNull(), "unknown product")))

    upsert(checked.where("reject_reason IS NOT NULL"), f"{SILVER}.orders_rejected",
           ["order_id", "product_id"])

    valid = checked.where("reject_reason IS NULL").select(
        "order_id", "order_date", F.col("customer_id").alias("customer_code"),
        "product_id", "product_code", "order_qty", "file_name")
    upsert(valid, f"{SILVER}.orders", ["order_id", "product_id"])
    return valid


def orders_to_gold_daily(valid):
    daily = valid.select(F.col("order_date").alias("date"), "order_id", "product_code",
                         "customer_code", F.col("order_qty").alias("sold_quantity"))
    upsert(daily, f"{GOLD}.sb_fact_orders", ["order_id", "product_code"])


def orders_to_gold_monthly(valid):
    """Recompute the full total of every month in this batch, so a rerun never double counts."""
    months = valid.select(F.trunc("order_date", "month").alias("month")).distinct()
    monthly = (spark.table(f"{GOLD}.sb_fact_orders")
               .withColumn("month", F.trunc("date", "month"))
               .join(months, "month")
               .groupBy(F.col("month").alias("date"), "product_code", "customer_code")
               .agg(F.sum("sold_quantity").alias("sold_quantity")))
    upsert(monthly, f"{GOLD}.fact_orders", ["date", "product_code", "customer_code"])


def waiting_files():
    return sorted(f for f in os.listdir(LANDING) if f.endswith(".csv"))


def archive(files):
    """Move files only after every write has succeeded."""
    for f in files:
        shutil.move(f"{LANDING}/{f}", f"{PROCESSED}/{f}", copy_function=shutil.copyfile)
