"""
Product feed: runs once a day.
Output: /Volumes/de_prod/dbx_landing_prod/landing/json_product_feed_1/

Record:
{
  "product_id": "product_17",
  "product_name": "Organic Milk 17",
  "category": "Dairy",
  "brand": "FreshFarm",
  "unit_price": 3.49,
  "is_active": true,
  "updated_at": "2026-12-09 06:00:00"
}
Daily changes: price changes, and some products are discontinued
(is_active=false).
"""
import random

from feed_common import fmt_ts, run_daily_master_feed

CATALOG = {
    "Dairy": (["Milk", "Cheese", "Yogurt", "Butter"], (1.5, 12.0)),
    "Bakery": (["Bread", "Croissant", "Muffin", "Bagel"], (1.0, 8.0)),
    "Produce": (["Apples", "Bananas", "Spinach", "Tomatoes"], (0.5, 6.0)),
    "Beverages": (["Juice", "Soda", "Coffee", "Tea"], (1.0, 15.0)),
    "Snacks": (["Chips", "Cookies", "Crackers", "Nuts"], (1.5, 9.0)),
    "Household": (["Detergent", "Paper Towels", "Soap", "Sponges"], (2.0, 25.0)),
    "Frozen": (["Pizza", "Ice Cream", "Peas", "Fries"], (2.5, 14.0)),
    "Proteins": (["Chicken", "Mutton", "Eggs", "Prawn","Fish"], (3.0, 20.0)),
    "Pantry": (["Rice", "Pasta", "Noodles", "Canned Soup"], (1.0, 10.0)),
}
BRANDS = ["FreshFarm", "DailyBest", "GreenLeaf", "HomeChoice", "ValueMart", "PrimePick"]
ADJECTIVES = ["Organic", "Classic", "Premium", "Family Size", "Lite", "Original"]

def make_record(n, ts):
    category = random.choice(list(CATALOG))
    items, (lo, hi) = CATALOG[category]
    return {
        "product_id": f"product_{n}",
        "product_name": f"{random.choice(ADJECTIVES)} {random.choice(items)} {n}",
        "category": category,
        "brand": random.choice(BRANDS),
        "unit_price": round(random.uniform(lo, hi), 2),
        "is_active": True,
        "updated_at": fmt_ts(ts),
    }


def mutate_record(rec, ts):
    if rec["is_active"] and random.random() < 0.1:
        rec["is_active"] = False                      # discontinued
    else:
        factor = random.uniform(0.85, 1.20)           # price change
        rec["unit_price"] = round(max(0.25, rec["unit_price"] * factor), 2)
    rec["updated_at"] = fmt_ts(ts)
    return rec


if __name__ == "__main__":
    run_daily_master_feed("product", "product_id", "product_",
                          make_record, mutate_record, __doc__)
