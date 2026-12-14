# Databricks notebook source
# MAGIC %md
# MAGIC # Orders: incremental load
# MAGIC December 2025 files arrive. Only new files are processed.

# COMMAND ----------

# MAGIC %run ../1_setup/utilities

# COMMAND ----------

# MAGIC %md
# MAGIC ## Simulate the new files arriving

# COMMAND ----------

source = os.path.abspath("../../data/child/orders/incremental")
done = set(os.listdir(PROCESSED))
for name in os.listdir(source):
    if name not in done:
        shutil.copyfile(f"{source}/{name}", f"{LANDING}/{name}")

files = waiting_files()
print(f"{len(files)} new files")

# COMMAND ----------

# MAGIC %md
# MAGIC Run the cells below only when the count above is more than zero.

# COMMAND ----------

if not files:
    dbutils.notebook.exit("No new files")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze: append the raw rows

# COMMAND ----------

batch = orders_to_bronze(files)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: validate, deduplicate, MERGE

# COMMAND ----------

valid = orders_to_silver(batch)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold: daily grain for the child company

# COMMAND ----------

orders_to_gold_daily(valid)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold: monthly grain, merged with the parent company

# COMMAND ----------

orders_to_gold_monthly(valid)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Archive the processed files

# COMMAND ----------

archive(files)
