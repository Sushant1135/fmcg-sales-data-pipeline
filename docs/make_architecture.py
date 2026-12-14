"""Draws docs/architecture.png.  Run: python docs/make_architecture.py"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

INK, MUTED, PAGE, WHITE = "#0b0b0b", "#52514e", "#fcfcfb", "#ffffff"
W, H = 1800, 1040

fig = plt.figure(figsize=(W / 100, H / 100), dpi=150, facecolor=PAGE)
ax = fig.add_axes([0, 0, 1, 1])
ax.set_xlim(0, W)
ax.set_ylim(H, 0)          # y grows downwards, like a screen
ax.axis("off")


def box(x, y, w, h, fill=WHITE, edge="#c3c2b7", lw=1.2, z=2):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0,rounding_size=12",
                                facecolor=fill, edgecolor=edge, linewidth=lw, zorder=z))


def text(x, y, s, size=11, color=INK, weight="normal", ha="center"):
    ax.text(x, y, s, fontsize=size, color=color, fontweight=weight, ha=ha, va="center", zorder=5)


def node(x, y, w, title, note, edge, h=70):
    box(x, y - h / 2, w, h, edge=edge, lw=1.6)
    text(x + w / 2, y - 11, title, 11, weight="bold")
    text(x + w / 2, y + 14, note, 9, MUTED)


def arrow(start, end, color=MUTED, dashed=False):
    ax.annotate("", xy=end, xytext=start, zorder=4,
                arrowprops=dict(arrowstyle="-|>", color=color, lw=1.5, shrinkA=0, shrinkB=0,
                                linestyle="--" if dashed else "-"))


text(30, 36, "FMCG Sales Data Integration Pipeline", 20, weight="bold", ha="left")
text(30, 72, "Databricks  |  PySpark  |  Delta Lake  |  Medallion architecture", 12, MUTED, ha="left")

# ---- stage columns: x, width, title, notebook folder, fill, edge ----
stages = [
    (30, 250, "1. SOURCE", "FuelBar CSVs in a volume", "#efeeea", "#8a8983"),
    (320, 250, "2. BRONZE", "raw, as received", "#f8ead9", "#b9772f"),
    (610, 250, "3. SILVER", "cleaned and validated", "#e9edf1", "#6f7f8f"),
    (900, 540, "4. GOLD", "business-ready star schema", "#fbf1cc", "#b8930f"),
    (1480, 290, "5. SERVING", "reporting", "#e3eefb", "#2a78d6"),
]
for x, w, title, sub, fill, edge in stages:
    box(x, 105, w, 795, fill=fill, edge=edge, z=1)
    text(x + w / 2, 135, title, 15, weight="bold")
    text(x + w / 2, 163, sub, 10, MUTED)

text(1035, 198, "FuelBar (child)", 11, weight="bold")
text(1305, 198, "Company-wide", 11, weight="bold")

E = [s[5] for s in stages]
rows = [
    (260, ("customers.csv", "customer id, name, city"), ("bronze.customers", "text columns + file name"),
     ("silver.customers", "dedupe, trim, fix city"), "sb_dim_customers", ("dim_customers", "both companies")),
    (380, ("products.csv", "name, id, category"), ("bronze.products", "text columns + file name"),
     ("silver.products", "spelling, variant, hash"), "sb_dim_products", ("dim_products", "both companies")),
    (500, ("gross_price.csv", "monthly prices"), ("bronze.gross_price", "text columns + file name"),
     ("silver.gross_price", "dates, bad values"), "sb_dim_gross_price", ("dim_gross_price", "one price per year")),
    (620, ("orders/landing/", "one file per day"), ("bronze.orders", "append only"),
     ("silver.orders", "validate, MERGE"), "sb_fact_orders", ("fact_orders", "monthly totals")),
]
for y, source, bronze, silver, child, parent in rows:
    node(45, y, 220, *source, E[0])
    node(335, y, 220, *bronze, E[1])
    node(625, y, 220, *silver, E[2])
    node(920, y, 230, child, "daily grain" if child.startswith("sb_fact") else "child dimension", E[3])
    node(1190, y, 230, *parent, E[3])
    for a, b in ((265, 335), (555, 625), (845, 920), (1150, 1190)):
        arrow((a, y), (b, y))

# rejected rows and processed files hang below the orders row
node(625, 735, 220, "silver.orders_rejected", "bad rows + reason", "#c0392b")
arrow((735, 655), (735, 700), "#c0392b")
node(45, 735, 220, "orders/processed/", "moved after success", E[0])
arrow((155, 655), (155, 700), dashed=True)

node(1190, 735, 230, "dim_date", "month, quarter, year", E[3])

# parent company data goes straight into gold
node(920, 835, 230, "Atlas Sports CSVs", "parent company, clean", E[3])
arrow((1150, 835), (1190, 835))
node(1190, 835, 230, "Initial Gold load", "into dim tables + fact_orders", E[3])

# gold -> view -> consumers
ax.plot([1420, 1450], [260, 260], color=MUTED, lw=1.5, zorder=3)
for y in (380, 500, 620, 735):
    ax.plot([1420, 1450], [y, y], color=MUTED, lw=1.5, zorder=3)
ax.plot([1450, 1450], [260, 735], color=MUTED, lw=1.5, zorder=3)
arrow((1450, 440), (1505, 440))
node(1505, 440, 240, "vw_fact_orders_enriched", "denormalised sales view", E[4], h=90)
node(1505, 600, 240, "Dashboard", "revenue, quantity, top products", E[4])
node(1505, 710, 240, "Genie", "ask questions in English", E[4])
arrow((1625, 485), (1625, 565))
ax.plot([1757, 1757], [440, 710], color=MUTED, lw=1.5, zorder=3)
ax.plot([1745, 1757], [440, 440], color=MUTED, lw=1.5, zorder=3)
arrow((1757, 710), (1745, 710))

# ---- orchestration strip ----
box(30, 925, 1740, 90, fill=WHITE)
text(50, 952, "Run order", 12, weight="bold", ha="left")
text(50, 988, "1_setup  →  2_dimension_data_processing  →  3_fact_data_processing (full load: Jul-Nov)  →  "
     "4_analytics  →  incremental load (Dec)", 11.5, ha="left")
text(1750, 952, "Dashboard, Genie and the scheduled Job are set up in the Databricks screen", 10, MUTED, ha="right")

fig.savefig(Path(__file__).with_name("architecture.png"), facecolor=PAGE)
