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
