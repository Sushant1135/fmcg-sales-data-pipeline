"""Writes docs/results.md (paste into README.md) and docs/top_products.png from a finished local run."""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

DOCS = Path(__file__).resolve().parent.parent / "docs"
GOLD = "spark_catalog.gold"
SALES = f"{GOLD}.vw_fact_orders_enriched"


def table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(v) for v in r) + " |" for r in rows]
    return "\n".join(lines)


def build_report(spark, full, incremental, units_full, units_incremental):
    DOCS.mkdir(exist_ok=True)
    q = lambda sql: spark.sql(sql).collect()

    loads = [(f"`{t}` rows", f"{full[t]:,}", f"{incremental[t]:,}") for t in full]
    loads.append(("FuelBar units sold", f"{units_full:,}", f"{units_incremental:,}"))

    cleaned = q("""SELECT b.customer_id, b.customer_name, coalesce(b.city, '(empty)'), s.customer_name, s.city
        FROM (SELECT DISTINCT customer_id, customer_name, city FROM spark_catalog.bronze.customers) b
        JOIN spark_catalog.silver.customers s ON b.customer_id = s.customer_id
        WHERE b.customer_name != s.customer_name OR b.city IS NULL OR b.city != s.city
        ORDER BY b.customer_id""")

    rejected = q("""SELECT reject_reason, count(*) FROM spark_catalog.silver.orders_rejected
        GROUP BY 1 ORDER BY 2 DESC""")

    yearly = q(f"""SELECT year, IF(platform = 'FuelBar', 'FuelBar', 'Atlas Sports') AS company,
        SUM(sold_quantity), SUM(total_amount_inr) FROM {SALES} GROUP BY 1, 2 ORDER BY 1, 2""")

    monthly = q(f"""SELECT date, month_name, SUM(sold_quantity), SUM(total_amount_inr) FROM {SALES}
        WHERE platform = 'FuelBar' GROUP BY 1, 2 ORDER BY 1""")

    top = q(f"""SELECT product, SUM(total_amount_inr) / 1e6 AS revenue FROM {SALES}
        GROUP BY product ORDER BY revenue DESC LIMIT 10""")

    fig, ax = plt.subplots(figsize=(9, 5), dpi=150)
    names = [r[0] for r in top][::-1]
    values = [r[1] for r in top][::-1]
    ax.set_facecolor("#fcfcfb")
    bars = ax.barh(names, values, color="#2a78d6", height=0.65)
    ax.bar_label(bars, labels=[f"{v:,.0f}" for v in values], padding=4, fontsize=9, color="#52514e")
    ax.set_title("Top 10 products by revenue, 2024-2025 (INR million)", loc="left", fontsize=12)
    for side in ("top", "right", "bottom"):
        ax.spines[side].set_visible(False)
    ax.spines["left"].set_color("#c3c2b7")
    ax.set_xticks([])
    ax.tick_params(axis="y", length=0, labelsize=9)
    fig.tight_layout()
    fig.savefig(DOCS / "top_products.png", facecolor="#fcfcfb")

    (DOCS / "results.md").write_text("\n\n".join([
        "## Results",
        "Produced by `python tests/run_local.py --report` on local Spark with the synthetic data in this repo. "
        "These are not Databricks or Delta Lake run outputs.",
        "### Full load, then incremental load",
        table(["Measure", "After full load (Jul-Nov)", "After incremental load (Dec)"], loads),
        "### Cleaning: customers before and after",
        table(["customer_id", "Raw name", "Raw city", "Clean name", "Clean city"],
              [(r[0], f"`{r[1]}`", r[2], r[3], r[4]) for r in cleaned]),
        "### Rejected order rows",
        table(["Reason", "Rows"], rejected),
        "### Combined sales of both companies",
        table(["Year", "Company", "Units", "Revenue (INR)"],
              [(r[0], r[1], f"{r[2]:,}", f"{r[3]:,.0f}") for r in yearly]),
        "### FuelBar month by month",
        table(["Month (2025)", "Units", "Revenue (INR)"],
              [(r[1], f"{r[2]:,}", f"{r[3]:,.0f}") for r in monthly]),
        "### Top products",
        "![Top 10 products by revenue](docs/top_products.png)",
    ]) + "\n")
    print("Report written to", DOCS)
