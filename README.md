# FMCG Sales Data Integration Pipeline

An end-to-end pipeline on Databricks for this situation: a large company (**Atlas Sports**) acquires a
small one (**FuelBar**), and both companies' sales must be reported from one place.

**Stack:** Python, SQL, PySpark, Databricks, Delta Lake, Medallion architecture

Built after a codebasics tutorial (see [Credits](#credits)). The code and synthetic data are written separately
and company names are made up.

## Architecture

```
FuelBar CSVs --> Bronze (raw, as received) --> Silver (cleaned) --> Gold (parent's shape)
                                                                      |
                                    Atlas Sports Gold tables ---------+--> views --> dashboard
```

Think of a restaurant kitchen. **Bronze** is the delivery crate: keep it exactly as it arrived.
**Silver** is washed and chopped. **Gold** is the plated dish that people actually consume.

## Results

Produced by `python tests/run_local.py --report` on local Spark with the synthetic data in this repo. These are not Databricks or Delta Lake run outputs.

### Full load, then incremental load

| Measure | After full load (Jul-Nov) | After incremental load (Dec) |
|---|---|---|
| `bronze.orders` rows | 1,708 | 2,040 |
| `silver.orders` rows | 1,507 | 1,790 |
| `silver.orders_rejected` rows | 170 | 213 |
| `gold.fact_orders` rows | 3,351 | 3,469 |
| FuelBar units sold | 46,739 | 54,926 |

### Cleaning: customers before and after

| customer_id | Raw name | Raw city | Clean name | Clean city |
|---|---|---|---|---|
| 789102 | `  healthy mart 02` | Hyderabad | Healthy Mart 02 | Hyderabad |
| 789103 | `Healthy Mart 03` | NewDelhi | Healthy Mart 03 | New Delhi |
| 789106 | `  healthy mart 06` | New Delhi | Healthy Mart 06 | New Delhi |
| 789108 | `Healthy Mart 08` | (empty) | Healthy Mart 08 | Hyderabad |
| 789110 | `  healthy mart 10` | Bengaluru | Healthy Mart 10 | Bengaluru |

### Rejected order rows

| Reason | Rows |
|---|---|
| unknown product | 171 |
| missing quantity | 22 |
| bad customer id | 20 |

### Combined sales of both companies

| Year | Company | Units | Revenue (INR) |
|---|---|---|---|
| 2024 | Atlas Sports | 234,522 | 664,448,550 |
| 2025 | Atlas Sports | 210,268 | 628,202,905 |
| 2025 | FuelBar | 54,926 | 14,622,546 |

### FuelBar month by month

| Month (2025) | Units | Revenue (INR) |
|---|---|---|
| July | 9,635 | 2,571,119 |
| August | 8,762 | 2,361,956 |
| September | 9,673 | 2,562,480 |
| October | 9,086 | 2,290,223 |
| November | 9,583 | 2,647,265 |
| December | 8,187 | 2,189,503 |

### Top products

![Top 10 products by revenue](docs/top_products.png)

## Project structure

```
data/                              sample CSV files (parent and child company)
data_generator/                    script that creates them
notebooks/
  1_setup/                         utilities, catalog setup, date dimension
  2_dimension_data_processing/     customers, products, pricing
  3_fact_data_processing/          full load, incremental load
  4_analytics/                     denormalised view, dashboard queries
tests/                             local test and results report
docs/                              chart
```

## Run it on Databricks Free Edition

1. Workspace > Create > Git folder, and paste this repo's URL.
2. Run the notebooks in this order:

| Order | Notebook | What it does |
|---|---|---|
| 1 | `1_setup/1_setup_catalog` | Creates catalog `fmcg`, loads parent tables. **Resets the project.** |
| 2 | `1_setup/2_dim_date_table_creation` | Month-level date dimension |
| 3 | `2_dimension_data_processing/1_customer_data_processing` | Duplicates, spaces, city typos |
| 4 | `2_dimension_data_processing/2_products_data_processing` | Spelling, variant, `product_code` |
| 5 | `2_dimension_data_processing/3_pricing_data_processing` | Date formats, bad prices |
| 6 | `3_fact_data_processing/1_full_load_fact` | July to November 2025 |
| 7 | `4_analytics/1_denormalised_views` | View for dashboard and Genie |
| 8 | `3_fact_data_processing/2_incremental_load_fact` | December arrives |

For orchestration, create a Job with tasks 3 to 8 in sequence (run 1 and 2 by hand, since 1 resets everything).
For the dashboard, use the queries in `notebooks/4_analytics/dashboard_queries.sql`.

The tutorial lands files in Amazon S3. This repo uses a Unity Catalog volume, so no AWS account is needed.

## Design decisions

| Problem | Decision | Why |
|---|---|---|
| Child sends daily orders, parent reports monthly | Keep daily in `sb_fact_orders`, roll up into `fact_orders` | No detail lost |
| A file may arrive twice | `MERGE` on `order_id, product_id` | Reruns do not duplicate |
| New days arrive for a month already loaded | Recompute that month's total and overwrite it | Adding would double count |
| Bad rows | Park in `orders_rejected` with a reason | Nothing disappears silently |
| Unusable product id in the master file | Reject its orders until the source is fixed | Guessing an id would corrupt sales |

Known limit: rows already in `orders_rejected` are not reprocessed automatically after a source fix.

## Test locally

```bash
pip install -r requirements.txt   # needs Java 17+
python tests/run_local.py
```

The test runs the notebook code on local Spark with Parquet tables and a stand-in for `MERGE`.
It checks the pipeline logic (monthly totals match daily, reruns change nothing, totals match
the CSVs). It does **not** test Delta Lake or Databricks itself.

## Credits

Use case and architecture: [codebasics](https://www.youtube.com/@codebasics), from their video
[End to End Data Engineering Project using Databricks Free Edition](https://youtu.be/U6ZUKWdfSLY).
Their original code and dataset are not included here; get them from the links in the video description.
