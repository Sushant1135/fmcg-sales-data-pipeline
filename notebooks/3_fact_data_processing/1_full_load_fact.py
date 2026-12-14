# Databricks notebook source
# MAGIC %md
# MAGIC # Orders: full (historical) load
# MAGIC July to November 2025. Run once, after the dimensions.

# COMMAND ----------

# MAGIC %run ../1_setup/utilities

# COMMAND ----------

files = waiting_files()
assert files, "Nothing in landing. Run 1_setup_catalog first."
print(f"{len(files)} files to load")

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
