# Databricks notebook source
# MAGIC %md
# MAGIC # Denormalised sales view
# MAGIC The one table that the dashboard and Genie read.

# COMMAND ----------

# MAGIC %run ../1_setup/utilities

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD}.vw_fact_orders_enriched AS
SELECT f.date, d.year, d.quarter, d.month_name,
       c.customer_code, c.customer, c.market, c.platform, c.channel,
       p.product_code, p.division, p.category, p.product, p.variant,
       f.sold_quantity, g.price_inr,
       f.sold_quantity * g.price_inr AS total_amount_inr
FROM {GOLD}.fact_orders f
LEFT JOIN {GOLD}.dim_date d ON f.date = d.month_start_date
LEFT JOIN {GOLD}.dim_customers c ON f.customer_code = c.customer_code
LEFT JOIN {GOLD}.dim_products p ON f.product_code = p.product_code
LEFT JOIN {GOLD}.dim_gross_price g ON f.product_code = g.product_code AND d.year = g.year
""")
