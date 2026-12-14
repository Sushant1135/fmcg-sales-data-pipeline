# Databricks notebook source
# MAGIC %md
# MAGIC # Shared settings and helpers
# MAGIC Every other notebook runs this first with `%run ./_config`.

# COMMAND ----------

import os
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

dbutils.widgets.text("catalog", "fmcg")
dbutils.widgets.text("data_root", "")

CATALOG = dbutils.widgets.get("catalog")
BRONZE, SILVER, GOLD = f"{CATALOG}.bronze", f"{CATALOG}.silver", f"{CATALOG}.gold"
# Raw files live in a Unity Catalog volume (the video uses Amazon S3 for this step).
DATA_ROOT = dbutils.widgets.get("data_root") or f"/Volumes/{CATALOG}/bronze/raw"
LANDING = f"{DATA_ROOT}/child/orders/landing"
PROCESSED = f"{DATA_ROOT}/child/orders/processed"
TABLE_FORMAT = "delta"

# COMMAND ----------

def read_csv(path):
    """Bronze reads everything as text: keep the raw data exactly as it arrived."""
    return (spark.read.option("header", True).csv(path)
            .select("*", F.col("_metadata.file_name").alias("source_file"))
            .withColumn("ingested_at", F.current_timestamp()))


def save(df, table):
    df.write.format(TABLE_FORMAT).mode("overwrite").option("overwriteSchema", True).saveAsTable(table)


def upsert(df, table, keys):
    """MERGE: update rows that already exist, insert the ones that don't."""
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
    """Try every date format seen in the source files; the first that fits wins."""
    text = F.regexp_replace(F.trim(F.col(column)), r"^[A-Za-z]+,\s*", "")  # drop "Tuesday, "
    formats = ["yyyy-MM-dd", "dd/MM/yyyy", "MMMM dd, yyyy"]
    return F.coalesce(*[F.to_date(F.try_to_timestamp(text, F.lit(f))) for f in formats])
