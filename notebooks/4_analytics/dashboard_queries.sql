-- Paste each query into a Databricks dashboard dataset.

-- Total revenue and quantity
SELECT SUM(total_amount_inr) AS total_revenue_inr, SUM(sold_quantity) AS total_quantity
FROM fmcg.gold.vw_fact_orders_enriched;

-- Top 10 products by revenue
SELECT product, SUM(total_amount_inr) AS revenue_inr
FROM fmcg.gold.vw_fact_orders_enriched
GROUP BY product ORDER BY revenue_inr DESC LIMIT 10;

-- Monthly revenue by company
SELECT date, IF(platform = 'FuelBar', 'FuelBar', 'Atlas Sports') AS company,
       SUM(total_amount_inr) AS revenue_inr
FROM fmcg.gold.vw_fact_orders_enriched
GROUP BY ALL ORDER BY date;

-- Revenue share by channel
SELECT channel, SUM(total_amount_inr) AS revenue_inr
FROM fmcg.gold.vw_fact_orders_enriched
GROUP BY channel ORDER BY revenue_inr DESC;
