-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Denormalised sales view
-- MAGIC The one table that the dashboard and Genie read.

-- COMMAND ----------

CREATE OR REPLACE VIEW fmcg.gold.vw_fact_orders_enriched AS
SELECT
    f.date,
    d.year,
    d.quarter,
    d.month_name,
    c.customer_code,
    c.customer,
    c.market,
    c.platform,
    c.channel,
    p.product_code,
    p.division,
    p.category,
    p.product,
    p.variant,
    f.sold_quantity,
    g.price_inr,
    f.sold_quantity * g.price_inr AS total_amount_inr
FROM fmcg.gold.fact_orders f
LEFT JOIN fmcg.gold.dim_date d
    ON f.date = d.month_start_date
LEFT JOIN fmcg.gold.dim_customers c
    ON f.customer_code = c.customer_code
LEFT JOIN fmcg.gold.dim_products p
    ON f.product_code = p.product_code
LEFT JOIN fmcg.gold.dim_gross_price g
    ON f.product_code = g.product_code AND d.year = g.year;
