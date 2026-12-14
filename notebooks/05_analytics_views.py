# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Analytics views (feed the dashboard and Genie from these)

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD}.vw_sales AS
SELECT f.date, YEAR(f.date) AS year, c.customer_code, c.customer, c.market, c.platform, c.channel,
       p.product_code, p.division, p.category, p.product, p.variant,
       f.sold_quantity, g.price_inr, f.sold_quantity * g.price_inr AS revenue_inr
FROM {GOLD}.fact_orders f
LEFT JOIN {GOLD}.dim_customers c ON f.customer_code = c.customer_code
LEFT JOIN {GOLD}.dim_products p ON f.product_code = p.product_code
LEFT JOIN {GOLD}.dim_gross_price g ON f.product_code = g.product_code AND YEAR(f.date) = g.year
""")

queries = {
    "vw_monthly_revenue": "SELECT date, division, SUM(revenue_inr) AS revenue_inr FROM {v} GROUP BY date, division",
    "vw_top_products": "SELECT division, product, SUM(revenue_inr) AS revenue_inr, "
                       "RANK() OVER (PARTITION BY division ORDER BY SUM(revenue_inr) DESC) AS rank_in_division "
                       "FROM {v} GROUP BY division, product",
    "vw_customer_revenue": "SELECT customer_code, customer, market, SUM(revenue_inr) AS revenue_inr "
                           "FROM {v} GROUP BY customer_code, customer, market",
}
for name, query in queries.items():
    spark.sql(f"CREATE OR REPLACE VIEW {GOLD}.{name} AS " + query.format(v=f"{GOLD}.vw_sales"))
