# Databricks notebook source
# MAGIC %md
# MAGIC # Products: Bronze → Silver → Gold

# COMMAND ----------

# MAGIC %run ../1_setup/utilities

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze

# COMMAND ----------

save(read_csv(f"{DATA_ROOT}/child/products.csv"), f"{BRONZE}.products")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver
# MAGIC ### 1. Remove duplicate products

# COMMAND ----------

silver = spark.table(f"{BRONZE}.products").dropDuplicates(["product_name"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Fix the "Protien" spelling

# COMMAND ----------

def fix_spelling(column):
    return F.regexp_replace(F.regexp_replace(column, "Protien", "Protein"), "protien", "protein")


silver = (silver.withColumn("product_name", fix_spelling("product_name"))
          .withColumn("category", F.initcap(fix_spelling("category"))))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Split `(60g)` out of the name into a `variant` column

# COMMAND ----------

silver = (silver.withColumn("variant", F.regexp_extract("product_name", r"\(([^)]*)\)", 1))
          .withColumn("product", F.trim(F.regexp_replace("product_name", r"\([^)]*\)", ""))))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Build a stable `product_code`
# MAGIC Source ids can be broken, so the code is a hash of the name. An invalid id becomes NULL.

# COMMAND ----------

silver = (silver.withColumn("product_code", F.sha2("product_name", 256))
          .withColumn("product_id",
                      F.when(F.col("product_id").rlike("^[0-9]+$"), F.col("product_id"))))
save(silver, f"{SILVER}.products")
silver.select("product", "variant", "category", "product_id").orderBy("product", "variant").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold

# COMMAND ----------

sb_dim = spark.table(f"{SILVER}.products").select(
    "product_code", F.lit("Nutrition").alias("division"), "category", "product", "variant")
save(sb_dim, f"{GOLD}.sb_dim_products")
upsert(sb_dim, f"{GOLD}.dim_products", ["product_code"])
