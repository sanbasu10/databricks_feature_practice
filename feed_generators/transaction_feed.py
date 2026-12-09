"""
Transaction feeds: run continuously, one feed per region.
Output (one folder per region):
  /Volumes/de_prod/dbx_landing_prod/landing/json_transaction_feed_england/
  /Volumes/de_prod/dbx_landing_prod/landing/json_transaction_feed_ireland/
  /Volumes/de_prod/dbx_landing_prod/landing/json_transaction_feed_wales/
  /Volumes/de_prod/dbx_landing_prod/landing/json_transaction_feed_scotland/
  /Volumes/de_prod/dbx_landing_prod/landing/json_transaction_feed_northern_ireland/

Every --interval-seconds it writes one file per region holding a JSON list
of CHANGE EVENTS (CDC):
[
  {
    "transaction_id": "TXN_3f2a9c1e5b7d",
    "customer_id": "Cust_42",
    "store_id": "Store_3",
    "billing_time": "2026-12-09 14:05:31",
    "products": [
      {"product_id": "product_17", "product_count": 2, "scan_time": "2026-12-09 14:03:10"},
      {"product_id": "product_88", "product_count": 1, "scan_time": "2026-12-09 14:04:02"}
    ],
    "operation": "INSERT",
    "operation_time": "2026-12-09 14:05:33.412"
  },
  ...
]

operation:
  INSERT  a new sale
  UPDATE  a correction to an earlier sale (quantity changed, a line
          removed or added). The record is the full corrected transaction.
  DELETE  the sale was voided. The record repeats the transaction as it was.
operation_time is when the change happened, with milliseconds. The
pipeline orders changes by it (AUTO CDC sequence_by), so the latest change
wins even if files arrive out of order.

UPDATE and DELETE events refer to transactions sent in earlier files of
the same region (this run only: the generator remembers the last
--memory transactions per region).

Every scan_time is earlier than its billing_time. Stores come from the
transaction's region; customers are from that region 85% of the time
(shoppers sometimes buy away from home). IDs come from the master feed
folders when they exist (active products, open stores only); without
them the generator falls back to the initial ID ranges.

Optional data-quality noise for practicing expectations (off by default):
  --bad-record-pct 2   about 2% of INSERTs get a defect: null customer_id,
                       product_count <= 0, scan_time after billing_time,
                       or an unknown store_id.
  --late-pct 5         about 5% of INSERTs have billing_time up to 2 hours
                       in the past (late-arriving data).

Examples:
  python transaction_feed.py                          all five regions
  python transaction_feed.py --regions england,wales  just these two
  python transaction_feed.py --update-pct 0 --delete-pct 0   inserts only

Stop with Ctrl+C or by cancelling the job, or use --run-minutes / --max-files.
"""
import copy
import random
import time
import uuid
from collections import OrderedDict
from datetime import datetime, timedelta, timezone

from feed_common import (INITIAL_COUNTS, REGIONS, feed_path, fmt_ts, load_current_state,
                         now_utc, parse_args, write_json_atomic)

REGION_ORDER = list(REGIONS.values())


def extra_args(p):
    p.add_argument("--regions", default=",".join(REGIONS),
                   help="Comma-separated regions to generate (default: all): "
                        + ", ".join(REGIONS))
    p.add_argument("--interval-seconds", type=float, default=10,
                   help="Seconds between rounds; each round writes one file per region")
    p.add_argument("--min-txn", type=int, default=5, help="Min new transactions per file")
    p.add_argument("--max-txn", type=int, default=50, help="Max new transactions per file")
    p.add_argument("--max-products", type=int, default=8, help="Max line items per transaction")
    p.add_argument("--update-pct", type=float, default=5.0,
                   help="UPDATE events per file, as a percent of its new transactions")
    p.add_argument("--delete-pct", type=float, default=2.0,
                   help="DELETE events per file, as a percent of its new transactions")
    p.add_argument("--memory", type=int, default=1000,
                   help="Recent transactions remembered per region for updates/deletes")
    p.add_argument("--run-minutes", type=float, default=None,
                   help="Stop after N minutes (default: run until stopped)")
    p.add_argument("--max-files", type=int, default=None,
                   help="Stop after N rounds (each round = one file per region)")
    p.add_argument("--refresh-minutes", type=float, default=15,
                   help="How often to re-read master data for valid IDs")
    p.add_argument("--bad-record-pct", type=float, default=0.0)
    p.add_argument("--late-pct", type=float, default=0.0)


def fmt_op_ts(ts: datetime) -> str:
    """Timestamp with milliseconds, so two changes to one transaction a
    fraction of a second apart still have different sequence values."""
    return ts.strftime("%Y-%m-%d %H:%M:%S.") + f"{ts.microsecond // 1000:03d}"


# ---------------------------------------------------------------------------
# Valid IDs from the master feeds
# ---------------------------------------------------------------------------
def load_ids(base_path):
    """Customers and stores grouped by region, plus active products.
    Falls back to the initial ID ranges if a feed hasn't run yet."""
    stores = load_current_state(feed_path(base_path, "store"), "store_id")
    customers = load_current_state(feed_path(base_path, "customer"), "customer_id")
    products = load_current_state(feed_path(base_path, "product"), "product_id")

    stores_by_region = {r: [] for r in REGION_ORDER}
    if stores:
        for sid, rec in stores.items():
            if rec.get("is_open", True) and rec.get("region") in stores_by_region:
                stores_by_region[rec["region"]].append(sid)
    else:
        # Same round-robin rule the store feed uses: Store_1 England, ...
        for n in range(1, INITIAL_COUNTS["store"] + 1):
            stores_by_region[REGION_ORDER[(n - 1) % len(REGION_ORDER)]].append(f"Store_{n}")

    customers_by_region = {r: [] for r in REGION_ORDER}
    for cid, rec in customers.items():
        if rec.get("region") in customers_by_region:
            customers_by_region[rec["region"]].append(cid)
    all_customers = list(customers) or [f"Cust_{n}" for n in
                                        range(1, INITIAL_COUNTS["customer"] + 1)]

    active_products = [k for k, v in products.items() if v.get("is_active", True)]
    if not active_products:
        active_products = [f"product_{n}" for n in range(1, INITIAL_COUNTS["product"] + 1)]

    return {"stores": stores_by_region, "customers": customers_by_region,
            "all_customers": all_customers, "products": active_products}


# ---------------------------------------------------------------------------
# Change events
# ---------------------------------------------------------------------------
def make_items(ids, n_items, first_scan, billing_time, exclude=()):
    """n_items line items scanned between first_scan and billing_time."""
    span = max(2.0, (billing_time - first_scan).total_seconds())
    choices = [p for p in ids["products"] if p not in exclude]
    return [{
        "product_id": pid,
        "product_count": random.choices([1, 2, 3, 4, 5, 6], weights=[50, 25, 10, 7, 5, 3])[0],
        "scan_time": fmt_ts(first_scan + timedelta(seconds=random.uniform(0, span - 1))),
    } for pid in random.sample(choices, min(n_items, len(choices)))]


def new_transaction(ids, region, args, now):
    billing_time = now - timedelta(seconds=random.randint(0, 30))
    if random.random() * 100 < args.late_pct:
        billing_time -= timedelta(minutes=random.randint(10, 120))
    # The customer scans items over a few minutes before paying.
    first_scan = billing_time - timedelta(seconds=random.randint(60, 900))
    products = make_items(ids, random.randint(1, args.max_products), first_scan, billing_time)
    products.sort(key=lambda p: p["scan_time"])

    local = ids["customers"][region]
    pool = local if local and random.random() < 0.85 else ids["all_customers"]
    stores = ids["stores"][region] or ["Store_99999"]   # no open store: shows up as unknown

    txn = {
        "transaction_id": f"TXN_{uuid.uuid4().hex[:12]}",
        "customer_id": random.choice(pool),
        "store_id": random.choice(stores),
        "billing_time": fmt_ts(billing_time),
        "products": products,
        "operation": "INSERT",
        "operation_time": fmt_op_ts(datetime.now(timezone.utc)),
    }

    if random.random() * 100 < args.bad_record_pct:
        defect = random.choice(["null_customer", "bad_count", "scan_after_bill", "unknown_store"])
        if defect == "null_customer":
            txn["customer_id"] = None
        elif defect == "bad_count":
            random.choice(products)["product_count"] = random.choice([0, -1])
        elif defect == "scan_after_bill":
            random.choice(products)["scan_time"] = fmt_ts(billing_time + timedelta(minutes=5))
        else:
            txn["store_id"] = "Store_99999"
    return txn


def corrected(txn, ids):
    """An UPDATE event: a copy of txn with one correction applied."""
    upd = copy.deepcopy(txn)
    lines = upd["products"]
    billing_time = datetime.strptime(upd["billing_time"], "%Y-%m-%d %H:%M:%S")
    change = random.choice(["quantity", "remove_line", "add_line"])
    if change == "remove_line" and len(lines) > 1:
        lines.pop(random.randrange(len(lines)))
    elif change == "add_line" or change == "remove_line":
        first_scan = datetime.strptime(lines[0]["scan_time"], "%Y-%m-%d %H:%M:%S") \
            if lines else billing_time - timedelta(minutes=5)
        lines.extend(make_items(ids, 1, first_scan, billing_time,
                                exclude={p["product_id"] for p in lines}))
        lines.sort(key=lambda p: p["scan_time"])
    else:
        line = random.choice(lines)
        delta = random.choice([-1, 1, 2]) if line["product_count"] > 1 else random.choice([1, 2])
        line["product_count"] += delta              # always a real change, never below 1
    upd["operation"] = "UPDATE"
    upd["operation_time"] = fmt_op_ts(datetime.now(timezone.utc))
    return upd


def voided(txn):
    """A DELETE event: the transaction as it was, marked DELETE."""
    dele = copy.deepcopy(txn)
    dele["operation"] = "DELETE"
    dele["operation_time"] = fmt_op_ts(datetime.now(timezone.utc))
    return dele


def make_batch(ids, region, recent, args, now):
    """One file's worth of events for one region. `recent` (transaction_id
    -> latest version) only holds transactions from EARLIER files, so an
    update or delete always follows its insert."""
    inserts = [new_transaction(ids, region, args, now)
               for _ in range(random.randint(args.min_txn, args.max_txn))]

    n_upd = round(len(inserts) * args.update_pct / 100 + random.random() - 0.5)
    n_del = round(len(inserts) * args.delete_pct / 100 + random.random() - 0.5)
    targets = random.sample(list(recent), min(max(0, n_upd) + max(0, n_del), len(recent)))
    updates = [corrected(recent[t], ids) for t in targets[:max(0, n_upd)]]
    deletes = [voided(recent[t]) for t in targets[max(0, n_upd):]]

    # Remember the latest version of each transaction; forget voided ones.
    for u in updates:
        recent[u["transaction_id"]] = u
    for d in deletes:
        del recent[d["transaction_id"]]
    for t in inserts:
        if t["customer_id"] is not None:
            recent[t["transaction_id"]] = t
    while len(recent) > args.memory:
        recent.popitem(last=False)

    return inserts + updates + deletes, len(inserts), len(updates), len(deletes)


def main():
    args = parse_args(__doc__, extra_args)
    slugs = [s.strip() for s in args.regions.split(",") if s.strip()]
    unknown = [s for s in slugs if s not in REGIONS]
    if unknown:
        raise SystemExit(f"Unknown region(s): {unknown}. Choose from {list(REGIONS)}")

    ids = load_ids(args.base_path)
    recent = {slug: OrderedDict() for slug in slugs}
    last_refresh = time.monotonic()
    deadline = time.monotonic() + args.run_minutes * 60 if args.run_minutes else None

    print(f"[transaction] regions {slugs}, every {args.interval_seconds}s; "
          f"stores per region: { {r: len(v) for r, v in ids['stores'].items()} }")
    rounds = 0
    try:
        while True:
            if time.monotonic() - last_refresh > args.refresh_minutes * 60:
                ids = load_ids(args.base_path)
                last_refresh = time.monotonic()

            now = now_utc()
            for slug in slugs:
                events, n_ins, n_upd, n_del = make_batch(ids, REGIONS[slug], recent[slug], args, now)
                path = write_json_atomic(feed_path(args.base_path, f"transaction_{slug}"),
                                         f"transaction_feed_{slug}", events, now)
                print(f"[transaction] {fmt_ts(now)} {slug}: {n_ins} insert, {n_upd} update, "
                      f"{n_del} delete -> {path}")
            rounds += 1

            if args.max_files and rounds >= args.max_files:
                break
            if deadline and time.monotonic() >= deadline:
                break
            time.sleep(args.interval_seconds)
    except KeyboardInterrupt:
        pass
    print(f"[transaction] stopped after {rounds} rounds")


if __name__ == "__main__":
    main()
