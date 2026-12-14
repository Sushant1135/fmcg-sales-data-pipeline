# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Orders: historical and incremental load
# MAGIC The same code handles both. It processes whatever is waiting in `landing/`,
# MAGIC then moves those files to `processed/`.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import shutil

new_files = sorted(f for f in os.listdir(LANDING) if f.endswith(".csv"))
print(f"{len(new_files)} new file(s) in landing")

# COMMAND ----------

def load_orders():
    batch = read_csv([f"{LANDING}/{f}" for f in new_files])
    batch.write.format(TABLE_FORMAT).mode("append").saveAsTable(f"{BRONZE}.orders")   # history is kept

    # ---- Silver: validate, deduplicate, attach product_code ----
    products = (spark.table(f"{SILVER}.products")
                .where("product_id IS NOT NULL").select("product_id", "product_code"))
    checked = (batch
               .dropDuplicates(["order_id", "product_id"])
               .withColumn("order_date", parse_date("order_placement_date"))
               .withColumn("order_qty", F.col("order_qty").cast("int"))
               .join(products, "product_id", "left")
               .withColumn("reject_reason",
                           F.when(F.col("order_date").isNull(), "bad date")
                           .when(~F.coalesce(F.col("customer_id").rlike("^[0-9]+$"), F.lit(False)), "bad customer id")
                           .when(F.col("order_qty").isNull(), "missing quantity")
                           .when(F.col("product_code").isNull(), "unknown product")))

    # Bad rows are not thrown away: they are parked with the reason so someone can fix them.
    upsert(checked.where("reject_reason IS NOT NULL"), f"{SILVER}.orders_rejected", ["order_id", "product_id"])

    valid = checked.where("reject_reason IS NULL").select(
        "order_id", "order_date", F.col("customer_id").alias("customer_code"),
        "product_id", "product_code", "order_qty", "source_file")
    upsert(valid, f"{SILVER}.orders", ["order_id", "product_id"])

    # ---- Gold (child, daily grain) ----
    daily = valid.select(F.col("order_date").alias("date"), "order_id", "product_code",
                         "customer_code", F.col("order_qty").alias("sold_quantity"))
    upsert(daily, f"{GOLD}.sb_fact_orders", ["order_id", "product_code"])

    # ---- Gold (company-wide, monthly grain) ----
    # Recompute the full total for each month this batch touched, then overwrite that total.
    # Adding the batch on top of the old total would double count on a rerun.
    months = valid.select(F.trunc("order_date", "month").alias("month")).distinct()
    monthly = (spark.table(f"{GOLD}.sb_fact_orders")
               .withColumn("month", F.trunc("date", "month"))
               .join(months, "month")
               .groupBy(F.col("month").alias("date"), "product_code", "customer_code")
               .agg(F.sum("sold_quantity").alias("sold_quantity")))
    upsert(monthly, f"{GOLD}.fact_orders", ["date", "product_code", "customer_code"])


if new_files:
    load_orders()
    for f in new_files:   # move only after every write has succeeded
        shutil.move(f"{LANDING}/{f}", f"{PROCESSED}/{f}", copy_function=shutil.copyfile)
