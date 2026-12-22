"""Generates two more daily batches, 4 and 5 January 2026.

On the 4th the order_lines file is late. It is written to data/late instead of data/landing, so the
pipeline meets a batch with a required file missing. The 5th is complete, and must wait for the 4th.
Standard library only. Run once: python3 generate_late_day.py
"""
import csv
import random
from pathlib import Path

random.seed(405)
HERE = Path(__file__).parent
LANDING = HERE / "data" / "landing"


def read(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def main():
    history = LANDING / "2023-2025-history"
    customers = sorted({r["customer_id"] for r in read(history / "customers.csv")})
    stores = read(history / "stores.csv")
    products = {r["product_id"]: r for r in read(history / "products.csv")}
    products.update({r["product_id"]: r for r in read(LANDING / "2026-01-02" / "products.csv")})
    next_id = max(int(r["order_id"][2:]) for r in read(LANDING / "2026-01-03" / "orders.csv")) + 1
    for day in ("2026-01-04", "2026-01-05"):
        orders, lines = [], []
        for customer in random.sample(customers, 60):
            store = random.choice(stores)
            order_id = f"SO{next_id}"
            next_id += 1
            orders.append({"order_id": order_id, "order_date": day, "customer_id": customer, "store_id": store["store_id"],
                           "channel": store["channel"], "payment_method": random.choice(["Card", "Digital Wallet"]),
                           "order_status": "Completed", "shipping_fee": "4.99" if store["channel"] == "Online" else "0.00"})
            for n, product in enumerate(random.sample(sorted(products), random.randint(1, 3)), start=1):
                price = products[product]["list_price"].replace("£", "").replace(",", "").strip()
                lines.append({"order_id": order_id, "line_number": n, "product_id": product,
                              "quantity": random.randint(1, 4), "unit_price": price,
                              "discount_pct": random.choice(["0.00", "0.00", "0.10"])})
        write(LANDING / day / "orders.csv", orders)
        late = day == "2026-01-04"
        write((HERE / "data" / "late" if late else LANDING) / day / "order_lines.csv", lines)
        print(day, len(orders), "orders", len(lines), "lines", "(lines arrive late)" if late else "")


if __name__ == "__main__":
    main()
