# Databricks notebook source
# MAGIC %md
# MAGIC # Date dimension
# MAGIC One row per month, matching the grain of `fact_orders`.

# COMMAND ----------

# MAGIC %run ../1_setup/utilities

# COMMAND ----------

months = spark.sql("""
    SELECT explode(sequence(DATE'2024-01-01', DATE'2025-12-01', INTERVAL 1 MONTH)) AS month_start_date
""")

# COMMAND ----------

dim_date = months.select(
    F.date_format("month_start_date", "yyyyMM").cast("int").alias("date_key"),
    "month_start_date",
    F.year("month_start_date").alias("year"),
    F.date_format("month_start_date", "MMMM").alias("month_name"),
    F.concat(F.lit("Q"), F.quarter("month_start_date")).alias("quarter"))
save(dim_date, f"{GOLD}.dim_date")
dim_date.show(5)
