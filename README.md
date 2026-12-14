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

Drawn by `python tests/run_local.py --report` from a local Spark run on the synthetic data in this repo.
These are not screenshots of a Databricks dashboard.

### Sales dashboard

![Sales dashboard](docs/dashboard.png)

### Pipeline report

![Pipeline report](docs/pipeline_report.png)

## Project structure

```
data/                              sample CSV files (parent and child company)
data_generator/                    script that creates them
notebooks/
  1_setup/                         utilities, catalog setup, date dimension
  2_dimension_data_processing/     customers, products, pricing
  3_fact_data_processing/          full load, incremental load
  4_analytics/                     denormalised view, dashboard queries
tests/                             local test and report images
docs/                              dashboard and report images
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
