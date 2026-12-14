# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Customers: Bronze -> Silver -> Gold

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

save(read_csv(f"{DATA_ROOT}/child/customers.csv"), f"{BRONZE}.customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: remove duplicates, tidy names, fix cities

# COMMAND ----------

CITY_FIXES = {"Bengalore": "Bengaluru", "Hyderbad": "Hyderabad", "NewDelhi": "New Delhi"}
# A missing value cannot be guessed. The business confirms it and we record it here.
CONFIRMED_CITY = spark.createDataFrame([("789108", "Hyderabad")], "customer_id STRING, confirmed_city STRING")

silver = (spark.table(f"{BRONZE}.customers")
          .dropDuplicates(["customer_id"])
          .withColumn("customer_name", F.initcap(F.trim("customer_name")))
          .replace(CITY_FIXES, subset=["city"])
          .join(CONFIRMED_CITY, "customer_id", "left")
          .withColumn("city", F.coalesce("city", "confirmed_city"))
          .drop("confirmed_city"))
save(silver, f"{SILVER}.customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold: reshape to the parent's columns and MERGE

# COMMAND ----------

gold = spark.table(f"{SILVER}.customers").select(
    F.col("customer_id").alias("customer_code"),
    F.concat_ws(" - ", "customer_name", F.coalesce("city", F.lit("Unknown"))).alias("customer"),
    F.lit("India").alias("market"),
    F.lit("FuelBar").alias("platform"),
    F.lit("Acquisition").alias("channel"))
upsert(gold, f"{GOLD}.dim_customers", ["customer_code"])
