"""Draws the README images (docs/dashboard.png, docs/pipeline_report.png) from a finished local run."""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

DOCS = Path(__file__).resolve().parent.parent / "docs"
SALES = "spark_catalog.gold.vw_fact_orders_enriched"

SURFACE, PAGE, INK, MUTED, LINE = "#fcfcfb", "#f0efec", "#0b0b0b", "#52514e", "#c3c2b7"
BLUE, ORANGE = "#2a78d6", "#eb6834"


def style(ax, title):
    ax.set_facecolor(SURFACE)
    ax.set_title(title, loc="left", fontsize=11, color=INK, pad=10)
    for side in ("top", "right", "left", "bottom"):
        ax.spines[side].set_visible(False)
    ax.tick_params(length=0, labelsize=9, colors=MUTED)


def bars(ax, title, names, values, fmt="{:,.0f}"):
    """Horizontal bars, first item on top, value written at the end of each bar."""
    style(ax, title)
    drawn = ax.barh(names[::-1], values[::-1], color=BLUE, height=0.62)
    ax.bar_label(drawn, labels=[fmt.format(v) for v in values[::-1]], padding=4, fontsize=9, color=MUTED)
    ax.set_xticks([])
    ax.set_xlim(0, max(values) * 1.15)


def columns(ax, title, names, values, fmt="{:,.1f}"):
    style(ax, title)
    drawn = ax.bar(names, values, color=BLUE, width=0.62)
    ax.bar_label(drawn, labels=[fmt.format(v) for v in values], padding=3, fontsize=9, color=MUTED)
    ax.set_yticks([])
    ax.set_ylim(0, max(values) * 1.15)
    ax.spines["bottom"].set_visible(True)
    ax.spines["bottom"].set_color(LINE)


def tile(ax, label, value):
    style(ax, "")
    ax.set_xticks([])
    ax.set_yticks([])
    ax.text(0.05, 0.68, label, fontsize=10, color=MUTED, transform=ax.transAxes)
    ax.text(0.05, 0.18, value, fontsize=24, color=INK, transform=ax.transAxes)


def build_report(spark, full, incremental, units_full, units_incremental):
    DOCS.mkdir(exist_ok=True)
    q = lambda sql: [tuple(r) for r in spark.sql(sql).collect()]
    dashboard(q)
    pipeline_report(q, full, incremental)
    print("Images written to", DOCS)


def dashboard(q):
    revenue, units, customers, products = q(f"""SELECT SUM(total_amount_inr), SUM(sold_quantity),
        COUNT(DISTINCT customer_code), COUNT(DISTINCT product_code) FROM {SALES}""")[0]
    top = q(f"""SELECT product, SUM(total_amount_inr) / 1e6 AS r FROM {SALES}
        GROUP BY product ORDER BY r DESC, product LIMIT 10""")
    channel = q(f"""SELECT channel, SUM(total_amount_inr) / 1e6 AS r FROM {SALES}
        GROUP BY channel ORDER BY r DESC""")
    quarterly = q(f"""SELECT concat(quarter, ' ', year), SUM(total_amount_inr) / 1e6 FROM {SALES}
        WHERE platform != 'FuelBar' GROUP BY year, quarter ORDER BY year, quarter""")
    monthly = q(f"""SELECT substr(month_name, 1, 3), SUM(total_amount_inr) / 1e6 FROM {SALES}
        WHERE platform = 'FuelBar' GROUP BY date, month_name ORDER BY date""")

    fig = plt.figure(figsize=(14, 10), dpi=130, facecolor=PAGE, layout="constrained")
    grid = fig.add_gridspec(3, 4, height_ratios=[0.55, 2.2, 1.7])
    fig.suptitle("Sales Insights: Atlas Sports + FuelBar (2024-2025)", x=0.01, ha="left",
                 fontsize=16, color=INK)
    tiles = [("Total revenue (INR)", f"{revenue / 1e6:,.0f} M"), ("Total quantity", f"{units:,}"),
             ("Customers", f"{customers}"), ("Products sold", f"{products}")]
    for i, (label, value) in enumerate(tiles):
        tile(fig.add_subplot(grid[0, i]), label, value)
    bars(fig.add_subplot(grid[1, :2]), "Top 10 products by revenue (INR M)", *map(list, zip(*top)))
    bars(fig.add_subplot(grid[1, 2:]), "Revenue by channel (INR M)", *map(list, zip(*channel)))
    columns(fig.add_subplot(grid[2, :2]), "Atlas Sports revenue by quarter (INR M, Q4 2025 has 2 months)",
            *map(list, zip(*quarterly)), fmt="{:,.0f}")
    columns(fig.add_subplot(grid[2, 2:]), "FuelBar revenue by month, 2025 (INR M)", *map(list, zip(*monthly)))
    fig.savefig(DOCS / "dashboard.png", facecolor=PAGE)
    plt.close(fig)


def pipeline_report(q, full, incremental):
    rejected = q("""SELECT reject_reason, count(*) AS n FROM spark_catalog.silver.orders_rejected
        GROUP BY 1 ORDER BY n DESC""")

    fig, (left, right) = plt.subplots(1, 2, figsize=(14, 4.8), dpi=130, facecolor=PAGE,
                                      layout="constrained", width_ratios=[1.5, 1])
    fig.suptitle("Pipeline report", x=0.01, ha="left", fontsize=16, color=INK)

    style(left, "Rows per table: full load vs after incremental load")
    names = list(full)
    for offset, data, colour, label in ((-0.2, full, BLUE, "Full load (Jul-Nov)"),
                                        (0.2, incremental, ORANGE, "After incremental (Dec)")):
        drawn = left.bar([i + offset for i in range(len(names))], [data[n] for n in names],
                         width=0.37, color=colour, label=label)
        left.bar_label(drawn, fmt="{:,.0f}", padding=3, fontsize=9, color=MUTED)
    left.set_xticks(range(len(names)), names)
    left.set_yticks([])
    left.set_ylim(0, max(incremental.values()) * 1.2)
    left.spines["bottom"].set_visible(True)
    left.spines["bottom"].set_color(LINE)
    left.legend(frameon=False, fontsize=9, labelcolor=MUTED)

    bars(right, "Rejected order rows by reason", *map(list, zip(*rejected)))
    fig.savefig(DOCS / "pipeline_report.png", facecolor=PAGE)
    plt.close(fig)
