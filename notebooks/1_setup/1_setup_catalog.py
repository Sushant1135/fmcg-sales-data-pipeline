# Databricks notebook source
# MAGIC %md
# MAGIC # Setup: catalog, schemas, files and parent company tables
# MAGIC **This resets the project.** All tables are dropped so the run starts clean.

# COMMAND ----------

# MAGIC %run ../1_setup/utilities

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create the catalog, schemas and volume

# COMMAND ----------

if CATALOG != "spark_catalog":
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")

for schema in (BRONZE, SILVER, GOLD):
    spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    spark.sql(f"CREATE SCHEMA {schema}")

if DATA_ROOT.startswith("/Volumes/"):
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {BRONZE}.raw")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Copy the CSV files from the repo into the volume

# COMMAND ----------

SOURCE = os.path.abspath("../../data")  # works when the repo is opened as a Databricks Git folder

for folder in (f"{DATA_ROOT}/parent", f"{DATA_ROOT}/child"):
    shutil.rmtree(folder, ignore_errors=True)
for folder in (f"{DATA_ROOT}/parent", f"{DATA_ROOT}/child", LANDING, PROCESSED):
    os.makedirs(folder, exist_ok=True)


def copy_files(source, target):
    # copyfile copies contents only: volumes do not accept permission or timestamp changes
    for name in os.listdir(source):
        if name.endswith(".csv"):
            shutil.copyfile(f"{source}/{name}", f"{target}/{name}")


copy_files(f"{SOURCE}/parent", f"{DATA_ROOT}/parent")
copy_files(f"{SOURCE}/child", f"{DATA_ROOT}/child")
copy_files(f"{SOURCE}/child/orders/full_load", LANDING)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Load the parent company's Gold tables

# COMMAND ----------

schemas = {
    "dim_customers": "customer_code STRING, customer STRING, market STRING, platform STRING, channel STRING",
    "dim_products": "product_code STRING, division STRING, category STRING, product STRING, variant STRING",
    "dim_gross_price": "product_code STRING, price_inr DOUBLE, year INT",
    "fact_orders": "date DATE, product_code STRING, customer_code STRING, sold_quantity BIGINT",
}
for table, schema in schemas.items():
    df = spark.read.option("header", True).schema(schema).csv(f"{DATA_ROOT}/parent/{table}.csv")
    save(df, f"{GOLD}.{table}")
