# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Prices: monthly child prices -> one price per product per year (the parent's grain)

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

save(read_csv(f"{DATA_ROOT}/child/gross_price.csv"), f"{BRONZE}.gross_price")

# COMMAND ----------

# Text like "unknown" becomes NULL; a negative sign is treated as an entry error.
silver = (spark.table(f"{BRONZE}.gross_price")
          .withColumn("month", parse_date("month"))
          .withColumn("gross_price",
                      F.abs(F.when(F.col("gross_price").rlike(r"^-?[0-9]+(\.[0-9]+)?$"),
                                   F.col("gross_price")).cast("double")))
          .join(spark.table(f"{SILVER}.products").select("product_id", "product_code")
                .where("product_id IS NOT NULL"), "product_id", "inner"))
save(silver, f"{SILVER}.gross_price")

# COMMAND ----------

# Latest valid monthly price within each year wins.
latest = Window.partitionBy("product_code", "year").orderBy(F.col("month").desc())
gold = (spark.table(f"{SILVER}.gross_price")
        .where("gross_price IS NOT NULL")
        .withColumn("year", F.year("month"))
        .withColumn("rank", F.row_number().over(latest))
        .where("rank = 1")
        .select("product_code", F.col("gross_price").alias("price_inr"), "year"))
upsert(gold, f"{GOLD}.dim_gross_price", ["product_code", "year"])
