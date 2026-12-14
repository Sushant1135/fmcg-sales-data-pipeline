"""Creates synthetic data for two FMCG companies.

Atlas Sports (parent): clean, monthly data that already lives in the warehouse.
FuelBar (acquired):    messy CSV exports, one orders file per day.

Every mess is injected on purpose so the pipeline has something real to clean.
"""
import csv
import random
from datetime import date, timedelta
from pathlib import Path

random.seed(42)
ROOT = Path(__file__).resolve().parent.parent / "data"


def write(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)


# ---------------- parent: Atlas Sports ----------------
def parent():
    markets = ["India", "USA", "Germany", "UK"]
    customers = [
        (str(70000001 + i), f"Atlas Retailer {i + 1:02d}", markets[i % 4],
         random.choice(["Brick & Mortar", "E-Commerce"]),
         random.choice(["Retailer", "Direct", "Distributor"]))
        for i in range(20)
    ]
    catalog = {"Cricket": ["Bat", "Ball", "Gloves"], "Badminton": ["Racket", "Shuttle"],
               "Football": ["Ball", "Boots"], "Fitness": ["Mat", "Dumbbell", "Band"]}
    products = []
    for division, items in catalog.items():
        for item in items:
            for variant in ("Standard", "Pro"):
                products.append((f"ATL{len(products) + 1:05d}", division, item,
                                 f"Atlas {division} {item}", variant))
    prices = []
    for p in products:
        base = random.randrange(300, 5000, 50)
        prices += [(p[0], base, 2024), (p[0], round(base * 1.06), 2025)]
    facts = []
    for year, month in [(2024, m) for m in range(1, 13)] + [(2025, m) for m in range(1, 12)]:
        for c in customers:
            for p in random.sample(products, 6):
                facts.append((date(year, month, 1).isoformat(), p[0], c[0], random.randint(20, 300)))

    out = ROOT / "parent"
    write(out / "dim_customers.csv", ["customer_code", "customer", "market", "platform", "channel"], customers)
    write(out / "dim_products.csv", ["product_code", "division", "category", "product", "variant"], products)
    write(out / "dim_gross_price.csv", ["product_code", "price_inr", "year"], prices)
    write(out / "fact_orders.csv", ["date", "product_code", "customer_code", "sold_quantity"], facts)


# ---------------- acquired company: FuelBar ----------------
def child():
    out = ROOT / "child"
    cities = ["Bengaluru", "Hyderabad", "New Delhi"]
    typos = {"Bengaluru": "Bengalore", "Hyderabad": "Hyderbad", "New Delhi": "NewDelhi"}
    ids = [str(789101 + i) for i in range(12)]
    customers = []
    for i, cid in enumerate(ids):
        name = f"Healthy Mart {i + 1:02d}"
        city = cities[i % 3]
        if i % 4 == 1:
            name = "  " + name.lower()      # stray spaces and casing
        if i % 5 == 2:
            city = typos[city]              # misspelt city
        if i == 7:
            city = ""                       # missing city
        customers.append((cid, name, city))
    customers += [customers[0], customers[3]]  # duplicate rows
    write(out / "customers.csv", ["customer_id", "customer_name", "city"], customers)

    lines = [("Energy Bar Choco Fudge", "energy bars", ["60g", "40g", "25g"]),
             ("Protien Bar Peanut Crunch", "protien bars", ["45g", "55g", "65g"]),
             ("Granola Honey Almond", "granola & cereals", ["400g", "300g", "200g"]),
             ("Oats Cookie Bites", "healthy snacks", ["500g", "350g", "180g"])]
    products, pid = [], 25890000
    for line, category, sizes in lines:
        for size in sizes:
            pid += 101
            products.append((f"FuelBar {line} ({size})", str(pid), category))
    broken = 10                               # this product has an unusable id in the master file
    master = [(n, "XYZ123" if i == broken else p, c) for i, (n, p, c) in enumerate(products)]
    master.append(master[2])                  # duplicate row
    write(out / "products.csv", ["product_name", "product_id", "category"], master)

    prices = []
    for i, (_, p, _) in enumerate(products):
        base = random.randrange(40, 400, 5)
        for month in range(7, 13):
            d = date(2025, month, 1)
            month_text = d.isoformat() if month % 2 else d.strftime("%d/%m/%Y")  # mixed formats
            value = base + (month - 7)
            if i == 1 and month == 12:
                value = "unknown"
            if i == 4 and month == 11:
                value = -value
            prices.append((month_text, p, value))
    write(out / "gross_price.csv", ["month", "product_id", "gross_price"], prices)

    header = ["order_id", "order_placement_date", "customer_id", "product_id", "order_qty"]
    order_no = 0
    day = date(2025, 7, 1)
    while day <= date(2025, 12, 31):
        rows = []
        for _ in range(random.randint(8, 14)):
            order_no += 1
            cid = random.choice(ids)
            p = random.choice(products)[1]
            qty = random.randint(1, 60)
            text = day.isoformat()
            if order_no % 7 == 0:
                text = day.strftime("%A, %B %d, %Y")   # "Tuesday, July 01, 2025"
            elif order_no % 11 == 0:
                text = day.strftime("%d/%m/%Y")
            if order_no % 97 == 0:
                cid = "INVALID"
            if order_no % 89 == 0:
                qty = ""
            rows.append((f"FB{order_no:07d}", text, cid, p, qty))
            if order_no % 53 == 0:
                rows.append(rows[-1])                  # duplicate line
        # Jul-Nov is the historical backfill; December arrives later as incremental files
        folder = "full_load" if day.month <= 11 else "incremental"
        write(out / "orders" / folder / f"orders_{day:%Y_%m_%d}.csv", header, rows)
        day += timedelta(days=1)


if __name__ == "__main__":
    parent()
    child()
    print("Data written to", ROOT)
