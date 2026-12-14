# Databricks notebook source
# MAGIC %md
# MAGIC # Customers: Bronze → Silver → Gold

# COMMAND ----------

# MAGIC %run ../1_setup/utilities

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze: load the file as it is

# COMMAND ----------

bronze = read_csv(f"{DATA_ROOT}/child/customers.csv")
save(bronze, f"{BRONZE}.customers")
bronze.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: clean one problem at a time
# MAGIC ### 1. Remove duplicate customers

# COMMAND ----------

silver = spark.table(f"{BRONZE}.customers").dropDuplicates(["customer_id"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Trim spaces and use title case

# COMMAND ----------

silver = silver.withColumn("customer_name", F.initcap(F.trim("customer_name")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Fix misspelt cities

# COMMAND ----------

CITY_FIXES = {"Bengalore": "Bengaluru", "Hyderbad": "Hyderabad", "NewDelhi": "New Delhi"}
silver = silver.replace(CITY_FIXES, subset=["city"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Fill the missing city
# MAGIC A missing value cannot be guessed. The business confirms it and we record it here.

# COMMAND ----------

confirmed = spark.createDataFrame([("789108", "Hyderabad")], "customer_id STRING, confirmed_city STRING")
silver = (silver.join(confirmed, "customer_id", "left")
          .withColumn("city", F.coalesce("city", "confirmed_city"))
          .drop("confirmed_city"))
save(silver, f"{SILVER}.customers")
silver.orderBy("customer_id").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold: child dimension, then MERGE into the parent's dimension

# COMMAND ----------

sb_dim = spark.table(f"{SILVER}.customers").select(
    F.col("customer_id").alias("customer_code"),
    F.concat_ws(" - ", "customer_name", F.coalesce("city", F.lit("Unknown"))).alias("customer"),
    F.lit("India").alias("market"),
    F.lit("FuelBar").alias("platform"),
    F.lit("Acquisition").alias("channel"))
save(sb_dim, f"{GOLD}.sb_dim_customers")
upsert(sb_dim, f"{GOLD}.dim_customers", ["customer_code"])
