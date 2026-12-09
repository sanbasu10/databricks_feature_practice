"""
Transaction feed: runs continuously.
Output: /Volumes/de_prod/dbx_landing_prod/landing/json_transaction_feed_1/

Every --interval-seconds it writes one file holding a JSON list of
transactions:
[
  {
    "transaction_id": "TXN_3f2a9c1e5b7d",
    "customer_id": "Cust_42",
    "store_id": "Store_3",
    "billing_time": "2026-12-09 14:05:31",
    "products": [
      {"product_id": "product_17", "product_count": 2, "scan_time": "2026-12-09 14:03:10"},
      {"product_id": "product_88", "product_count": 1, "scan_time": "2026-12-09 14:04:02"}
    ]
  },
  ...
]
Every scan_time is earlier than its billing_time. transaction_id is an
extra field (not in your sample) for dedup and as a merge key; drop it if
you don't want it.

Customer, store and product IDs come from the master feed folders when
they exist (active products and open stores only), so joins match.
Without them it falls back to the initial ID ranges.

Optional data-quality noise for practicing expectations (off by default):
  --bad-record-pct 2   about 2% of records get a defect: null customer_id,
                       product_count <= 0, scan_time after billing_time,
                       or an unknown store_id.
  --late-pct 5         about 5% of records have billing_time up to 2 hours
                       in the past (late-arriving data, for watermarks).

Stop with Ctrl+C or by cancelling the job, or use --run-minutes / --max-files.
"""
import random
import time
import uuid
from datetime import timedelta

from feed_common import (INITIAL_COUNTS, feed_path, fmt_ts, load_current_state,
                         now_utc, parse_args, write_json_atomic)


def extra_args(p):
    p.add_argument("--interval-seconds", type=float, default=10,
                   help="Seconds between files (default: %(default)s)")
    p.add_argument("--min-txn", type=int, default=5, help="Min transactions per file")
    p.add_argument("--max-txn", type=int, default=50, help="Max transactions per file")
    p.add_argument("--max-products", type=int, default=8, help="Max line items per transaction")
    p.add_argument("--run-minutes", type=float, default=None,
                   help="Stop after N minutes (default: run until stopped)")
    p.add_argument("--max-files", type=int, default=None, help="Stop after N files")
    p.add_argument("--refresh-minutes", type=float, default=15,
                   help="How often to re-read master data for valid IDs")
    p.add_argument("--bad-record-pct", type=float, default=0.0)
    p.add_argument("--late-pct", type=float, default=0.0)


def load_ids(base_path):
    """Valid IDs from the master feeds, or the initial ranges if a feed
    hasn't been generated yet."""
    def from_feed(feed, key, prefix, active_flag=None):
        state = load_current_state(feed_path(base_path, feed), key)
        if active_flag:
            state = {k: v for k, v in state.items() if v.get(active_flag, True)}
        if state:
            return list(state)
        return [f"{prefix}{n}" for n in range(1, INITIAL_COUNTS[feed] + 1)]

    return {
        "customer": from_feed("customer", "customer_id", "Cust_"),
        "store": from_feed("store", "store_id", "Store_", "is_open"),
        "product": from_feed("product", "product_id", "product_", "is_active"),
    }


def make_transaction(ids, args, now):
    billing_time = now - timedelta(seconds=random.randint(0, 30))
    if random.random() * 100 < args.late_pct:
        billing_time -= timedelta(minutes=random.randint(10, 120))

    n_items = random.randint(1, args.max_products)
    # Customer scans items over a few minutes before paying.
    first_scan = billing_time - timedelta(seconds=random.randint(60, 900))
    span = (billing_time - first_scan).total_seconds()
    scan_offsets = sorted(random.uniform(0, span - 1) for _ in range(n_items))

    products = [{
        "product_id": pid,
        "product_count": random.choices([1, 2, 3, 4, 5, 6], weights=[50, 25, 10, 7, 5, 3])[0],
        "scan_time": fmt_ts(first_scan + timedelta(seconds=off)),
    } for pid, off in zip(random.sample(ids["product"], n_items), scan_offsets)]

    txn = {
        "transaction_id": f"TXN_{uuid.uuid4().hex[:12]}",
        "customer_id": random.choice(ids["customer"]),
        "store_id": random.choice(ids["store"]),
        "billing_time": fmt_ts(billing_time),
        "products": products,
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


def main():
    args = parse_args(__doc__, extra_args)
    out_dir = feed_path(args.base_path, "transaction")
    ids = load_ids(args.base_path)
    last_refresh = time.monotonic()
    deadline = time.monotonic() + args.run_minutes * 60 if args.run_minutes else None

    print(f"[transaction] writing to {out_dir} every {args.interval_seconds}s "
          f"({len(ids['customer'])} customers, {len(ids['store'])} stores, "
          f"{len(ids['product'])} products)")
    files = 0
    try:
        while True:
            if time.monotonic() - last_refresh > args.refresh_minutes * 60:
                ids = load_ids(args.base_path)
                last_refresh = time.monotonic()

            now = now_utc()
            batch = [make_transaction(ids, args, now)
                     for _ in range(random.randint(args.min_txn, args.max_txn))]
            path = write_json_atomic(out_dir, "transaction_feed", batch, now)
            files += 1
            print(f"[transaction] {fmt_ts(now)} wrote {len(batch)} txns -> {path}")

            if args.max_files and files >= args.max_files:
                break
            if deadline and time.monotonic() >= deadline:
                break
            time.sleep(args.interval_seconds)
    except KeyboardInterrupt:
        pass
    print(f"[transaction] stopped after {files} files")


if __name__ == "__main__":
    main()
