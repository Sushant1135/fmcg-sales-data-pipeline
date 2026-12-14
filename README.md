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

## Run it on Databricks Free Edition

1. Workspace > Create > Git folder, and paste this repo's URL.
2. Run the notebooks in `notebooks/` in order:

| Notebook | What it does |
|---|---|
| `00_setup` | Creates catalog `fmcg`, loads parent tables. **Resets the project.** |
| `01_dim_customers` | Deduplicate, trim, fix city typos, merge into Gold |
| `02_dim_products` | Fix spelling, split variant, hash-based `product_code` |
| `03_dim_gross_price` | Mixed date formats, bad prices, one price per year |
| `04_fact_orders` | Historical load (July to November 2025) |
| `05_analytics_views` | Denormalised sales view and report views |
| `06_simulate_new_files` | December's files arrive; run `04` again for the incremental load |

For orchestration, create a Job with tasks `01`, `02`, `03`, `04`, `05` in sequence
(run `00_setup` by hand, since it resets everything).
For reporting, build a dashboard or Genie space on `fmcg.gold.vw_sales`.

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
