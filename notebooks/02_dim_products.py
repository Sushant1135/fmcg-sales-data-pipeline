# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Products: Bronze -> Silver -> Gold

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

save(read_csv(f"{DATA_ROOT}/child/products.csv"), f"{BRONZE}.products")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver
# MAGIC - fix the "Protien" spelling
# MAGIC - split `(60g)` out of the name into a `variant` column
# MAGIC - build a stable `product_code` by hashing the name, because source ids can be broken

# COMMAND ----------

def fix_spelling(column):
    return F.regexp_replace(F.regexp_replace(column, "Protien", "Protein"), "protien", "protein")


silver = (spark.table(f"{BRONZE}.products")
          .dropDuplicates(["product_name"])
          .withColumn("product_name", fix_spelling("product_name"))
          .withColumn("category", F.initcap(fix_spelling("category")))
          .withColumn("variant", F.regexp_extract("product_name", r"\(([^)]*)\)", 1))
          .withColumn("product", F.trim(F.regexp_replace("product_name", r"\([^)]*\)", "")))
          .withColumn("product_code", F.sha2("product_name", 256))
          .withColumn("product_id",
                      F.when(F.col("product_id").rlike("^[0-9]+$"), F.col("product_id"))))  # else NULL
save(silver, f"{SILVER}.products")

# COMMAND ----------

gold = spark.table(f"{SILVER}.products").select(
    "product_code", F.lit("Nutrition").alias("division"), "category", "product", "variant")
upsert(gold, f"{GOLD}.dim_products", ["product_code"])
