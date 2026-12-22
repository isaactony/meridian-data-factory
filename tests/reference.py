"""A plain-Python version of the whole load, used to know what gold must contain.

It shares no code with the dataflow or the notebook. Standard library only.
    python3 tests/reference.py     writes tests/expected_totals.json
"""
import csv
import json
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d", "%d-%b-%Y")
CENT = Decimal("0.01")


def read(batch, prefix):
    rows = []
    for source in ("landing", "late"):
        for path in sorted((ROOT / "data" / source / batch).glob(prefix + "*.csv")):
            with open(path, newline="", encoding="utf-8") as f:
                rows += csv.DictReader(f)
    return rows


def parse_date(text):
    for fmt in FORMATS:
        try:
            return datetime.strptime(text.strip(), fmt).date()
        except ValueError:
            pass
    return None


def money(text):
    return Decimal(text.strip().replace("£", "").replace("$", "").replace(",", "").replace(" ", ""))


def batches():
    return sorted(p.name for p in (ROOT / "data" / "landing").iterdir() if p.is_dir())


def load(names=None):
    cost, fact = {}, {}
    for batch in names or batches():
        cost.update({r["product_id"].strip(): money(r["unit_cost"]) for r in read(batch, "products")})
        orders = {r["order_id"].strip(): r for r in read(batch, "orders")}
        for r in read(batch, "order_lines"):
            order, quantity = orders.get(r["order_id"].strip()), int(r["quantity"])
            if not order or order["order_status"].strip() == "Cancelled" or quantity <= 0:
                continue
            gross = quantity * money(r["unit_price"])
            net = gross - (gross * Decimal(r["discount_pct"].strip() or "0")).quantize(CENT, ROUND_HALF_UP)
            fact[(order["order_id"].strip(), int(r["line_number"]))] = (
                parse_date(order["order_date"]).year, net, net - quantity * cost[r["product_id"].strip()])
    return fact


def totals(names=None):
    out = {}
    for (order_id, _), (year, net, profit) in load(names).items():
        y = out.setdefault(str(year), {"orders": set(), "lines": 0, "net_sales": Decimal(0), "gross_profit": Decimal(0)})
        y["orders"].add(order_id)
        y["lines"] += 1
        y["net_sales"] += net
        y["gross_profit"] += profit
    return {y: {"orders": len(v["orders"]), "lines": v["lines"], "net_sales": str(v["net_sales"]), "gross_profit": str(v["gross_profit"])}
            for y, v in sorted(out.items())}


if __name__ == "__main__":
    (ROOT / "tests" / "expected_totals.json").write_text(json.dumps(totals(), indent=2) + "\n")
    print(json.dumps(totals(), indent=2))
    print("after 3 January:", totals(batches()[:4])["2026"])
