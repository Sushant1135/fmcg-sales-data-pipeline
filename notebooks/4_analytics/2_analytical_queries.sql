-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Analytical queries
-- MAGIC Use these as dashboard datasets.

-- COMMAND ----------

-- Total revenue and quantity
SELECT
    SUM(total_amount_inr) AS total_revenue_inr,
    SUM(sold_quantity)    AS total_quantity
FROM fmcg.gold.vw_fact_orders_enriched;

-- COMMAND ----------

-- Top 10 products by revenue
SELECT
    product,
    SUM(total_amount_inr) AS revenue_inr
FROM fmcg.gold.vw_fact_orders_enriched
GROUP BY product
ORDER BY revenue_inr DESC
LIMIT 10;

-- COMMAND ----------

-- Monthly revenue by company
SELECT
    date,
    CASE WHEN platform = 'FuelBar' THEN 'FuelBar' ELSE 'Atlas Sports' END AS company,
    SUM(total_amount_inr) AS revenue_inr
FROM fmcg.gold.vw_fact_orders_enriched
GROUP BY 1, 2
ORDER BY 1, 2;

-- COMMAND ----------

-- Revenue share by channel
SELECT
    channel,
    SUM(total_amount_inr) AS revenue_inr,
    ROUND(100 * SUM(total_amount_inr) / SUM(SUM(total_amount_inr)) OVER (), 1) AS share_pct
FROM fmcg.gold.vw_fact_orders_enriched
GROUP BY channel
ORDER BY revenue_inr DESC;

-- COMMAND ----------

-- Best 3 products in each division
WITH product_revenue AS (
    SELECT
        division,
        product,
        SUM(total_amount_inr) AS revenue_inr
    FROM fmcg.gold.vw_fact_orders_enriched
    GROUP BY division, product
)
SELECT
    division,
    product,
    revenue_inr,
    RANK() OVER (PARTITION BY division ORDER BY revenue_inr DESC) AS rank_in_division
FROM product_revenue
QUALIFY rank_in_division <= 3;

-- COMMAND ----------

-- Month-on-month revenue growth
WITH monthly AS (
    SELECT
        date,
        SUM(total_amount_inr) AS revenue_inr
    FROM fmcg.gold.vw_fact_orders_enriched
    GROUP BY date
)
SELECT
    date,
    revenue_inr,
    ROUND(100 * (revenue_inr / LAG(revenue_inr) OVER (ORDER BY date) - 1), 1) AS growth_pct
FROM monthly
ORDER BY date;
