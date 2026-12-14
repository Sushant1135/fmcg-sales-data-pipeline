# Databricks notebook source
# MAGIC %md
# MAGIC # Prices: Bronze → Silver → Gold
# MAGIC The child has monthly prices. The parent keeps one price per product per year.

# COMMAND ----------

# MAGIC %run ../1_setup/utilities

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze

# COMMAND ----------

save(read_csv(f"{DATA_ROOT}/child/gross_price.csv"), f"{BRONZE}.gross_price")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver
# MAGIC ### 1. Parse the mixed date formats

# COMMAND ----------

silver = spark.table(f"{BRONZE}.gross_price").withColumn("month", parse_date("month"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Clean the price
# MAGIC Text such as "unknown" becomes NULL. A negative sign is treated as an entry error.

# COMMAND ----------

is_number = F.col("gross_price").rlike(r"^-?[0-9]+(\.[0-9]+)?$")
silver = silver.withColumn("gross_price", F.abs(F.when(is_number, F.col("gross_price")).cast("double")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Attach the product code

# COMMAND ----------

products = (spark.table(f"{SILVER}.products")
            .where("product_id IS NOT NULL")
            .select("product_id", "product_code"))
silver = silver.join(products, "product_id", "inner")
save(silver, f"{SILVER}.gross_price")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold: the latest valid price of each year

# COMMAND ----------

latest = Window.partitionBy("product_code", "year").orderBy(F.col("month").desc())
sb_dim = (spark.table(f"{SILVER}.gross_price")
          .where("gross_price IS NOT NULL")
          .withColumn("year", F.year("month"))
          .withColumn("rank", F.row_number().over(latest))
          .where("rank = 1")
          .select("product_code", F.col("gross_price").alias("price_inr"), "year"))
save(sb_dim, f"{GOLD}.sb_dim_gross_price")
upsert(sb_dim, f"{GOLD}.dim_gross_price", ["product_code", "year"])
