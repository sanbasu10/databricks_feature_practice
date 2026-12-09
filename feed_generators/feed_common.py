"""
Shared helpers for the landing-zone feed generators.

All four feeds use the same ID scheme so they join cleanly downstream:
    product_id  -> product_<n>
    store_id    -> Store_<n>
    customer_id -> Cust_<n>

Files are written atomically: first to a hidden "_tmp_..." name (Spark and
Auto Loader ignore files that start with "_" or "."), then renamed. A
streaming reader never sees a half-written file.
"""
import argparse
import glob
import json
import os
import random
import uuid
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# Landing paths (Unity Catalog volume)
# ---------------------------------------------------------------------------
BASE_PATH = "/Volumes/de_prod/dbx_landing_prod/landing"

# ---------------------------------------------------------------------------
# Regions: one transaction feed per region
# ---------------------------------------------------------------------------
# slug (used in folder names and CLI options) -> region name (used in data)
REGIONS = {
    "england": "England",
    "ireland": "Ireland",
    "wales": "Wales",
    "scotland": "Scotland",
    "northern_ireland": "Northern Ireland",
}

FEED_DIRS = {
    "product": "json_product_feed_1",
    "store": "json_store_feed_1",
    "customer": "json_customer_feed_1",
    # transaction_england -> json_transaction_feed_england, and so on
    **{f"transaction_{slug}": f"json_transaction_feed_{slug}" for slug in REGIONS},
}

# Starting sizes of the master data, used on the first run.
# 25 stores = 5 per region.
INITIAL_COUNTS = {"product": 500, "store": 25, "customer": 2000}

# Republic of Ireland locations (city, county). The store and customer
# feeds add these to their UK location lists.
IRELAND_LOCATIONS = [
    ("Dublin", "County Dublin"),
    ("Cork", "County Cork"),
    ("Galway", "County Galway"),
    ("Limerick", "County Limerick"),
    ("Waterford", "County Waterford"),
]
_IRELAND_COUNTIES = {county for _, county in IRELAND_LOCATIONS}


def region_for(county: str) -> str:
    """Region of a (city, county) location. In the location lists, Scotland,
    Wales and Northern Ireland use the country as the county; any other UK
    county is in England."""
    if county in ("Scotland", "Wales", "Northern Ireland"):
        return county
    if county in _IRELAND_COUNTIES:
        return "Ireland"
    return "England"

TS_FORMAT = "%Y-%m-%d %H:%M:%S"


def now_utc() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


def fmt_ts(ts: datetime) -> str:
    return ts.strftime(TS_FORMAT)


def feed_path(base_path: str, feed: str) -> str:
    return os.path.join(base_path, FEED_DIRS[feed])


def parse_args(description: str, extra=None):
    """Shared CLI options. parse_known_args ignores the extra arguments
    Databricks adds when a script runs as a job task."""
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--base-path", default=os.environ.get("FEED_BASE_PATH", BASE_PATH),
                   help="Landing volume root (default: %(default)s)")
    p.add_argument("--seed", type=int, default=None,
                   help="Random seed, for reproducible output")
    if extra:
        extra(p)
    args, _ = p.parse_known_args()
    if args.seed is not None:
        random.seed(args.seed)
    return args


def write_json_atomic(directory: str, prefix: str, records: list, ts: datetime) -> str:
    """Write records as one JSON array file. Returns the final path."""
    os.makedirs(directory, exist_ok=True)
    # Microseconds from the wall clock, so names sort in write order even
    # when several files are written within one second.
    written = datetime.now(timezone.utc)
    name = f"{prefix}_{written.strftime('%Y%m%d_%H%M%S_%f')}_{uuid.uuid4().hex[:8]}.json"
    final_path = os.path.join(directory, name)
    tmp_path = os.path.join(directory, f"_tmp_{name}")
    with open(tmp_path, "w") as f:
        json.dump(records, f, indent=2)
    os.replace(tmp_path, final_path)
    return final_path


def list_feed_files(directory: str) -> list:
    """Published (non-hidden) feed files, oldest first. File names start
    with a timestamp, so name order is time order."""
    files = glob.glob(os.path.join(directory, "*.json"))
    return sorted(f for f in files if not os.path.basename(f).startswith(("_", ".")))


def load_current_state(directory: str, key: str) -> dict:
    """Rebuild current master data by replaying every file in the feed
    folder; the latest version of each key wins. The landing folder is
    the generator's only state, so there is no separate state file to
    keep in sync."""
    state = {}
    for path in list_feed_files(directory):
        with open(path) as f:
            for rec in json.load(f):
                state[rec[key]] = rec
    return state


def next_id_number(state: dict, prefix: str) -> int:
    nums = [int(k.split("_", 1)[1]) for k in state if k.startswith(prefix)]
    return max(nums, default=0) + 1


def run_daily_master_feed(feed: str, key: str, id_prefix: str,
                          make_record, mutate_record, description: str):
    """Shared driver for the three once-a-day master-data feeds.

    First run: writes a full initial load.
    Later runs (--mode incremental, the default): writes only the new and
    changed records, like a typical CDC/delta extract.
    --mode snapshot: writes the full current table every day instead.
    """
    def extra(p):
        p.add_argument("--mode", choices=["incremental", "snapshot"], default="incremental",
                       help="incremental = new + changed rows only; snapshot = full table")
        p.add_argument("--change-pct", type=float, default=5.0,
                       help="Percent of existing records changed per run")
        p.add_argument("--new-pct", type=float, default=2.0,
                       help="New records per run, as a percent of the current count")

    args = parse_args(description, extra)
    out_dir = feed_path(args.base_path, feed)
    ts = now_utc()

    state = load_current_state(out_dir, key)
    changed = {}

    if not state:
        for n in range(1, INITIAL_COUNTS[feed] + 1):
            rec = make_record(n, ts)
            changed[rec[key]] = rec
        print(f"[{feed}] first run: initial load of {len(changed)} records")
    else:
        existing = list(state.values())
        n_change = max(1, round(len(existing) * args.change_pct / 100))
        for rec in random.sample(existing, min(n_change, len(existing))):
            new_rec = mutate_record(dict(rec), ts)
            changed[new_rec[key]] = new_rec

        start = next_id_number(state, id_prefix)
        n_new = max(1, round(len(existing) * args.new_pct / 100))
        for n in range(start, start + n_new):
            rec = make_record(n, ts)
            changed[rec[key]] = rec
        print(f"[{feed}] {n_change} changed, {n_new} new records")

    if args.mode == "snapshot":
        state.update(changed)
        records = sorted(state.values(), key=lambda r: int(r[key].split("_", 1)[1]))
    else:
        records = list(changed.values())

    path = write_json_atomic(out_dir, f"{feed}_feed", records, ts)
    print(f"[{feed}] wrote {len(records)} records -> {path}")
    return path
