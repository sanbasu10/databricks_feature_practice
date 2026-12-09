"""
Store feed: runs once a day.
Output: /Volumes/de_prod/dbx_landing_prod/landing/json_store_feed_1/

Record:
{
  "store_id": "Store_3",
  "store_name": "Downtown Market #3",
  "city": "Austin",
  "state": "TX",
  "store_type": "Supermarket",
  "manager_name": "Priya Shah",
  "opened_date": "2019-04-12",
  "is_open": true,
  "updated_at": "2026-12-09 06:00:00"
}
Daily changes: manager changes, store type changes, and occasional
closures (is_open=false).
"""
import random
from datetime import timedelta

from feed_common import fmt_ts, run_daily_master_feed

LOCATIONS = [
    ("London", "Greater London"),
    ("Manchester", "Greater Manchester"),
    ("Birmingham", "West Midlands"),
    ("Leeds", "West Yorkshire"),
    ("Liverpool", "Merseyside"),
    ("Bristol", "South West"),
    ("Sheffield", "South Yorkshire"),
    ("Newcastle", "Tyne and Wear"),
    ("Nottingham", "Nottinghamshire"),
    ("Leicester", "Leicestershire"),
    ("Coventry", "West Midlands"),
    ("Bradford", "West Yorkshire"),
    ("Cambridge", "Cambridgeshire"),
    ("Oxford", "Oxfordshire"),
    ("York", "North Yorkshire"),
    ("Bath", "Somerset"),
    ("Brighton", "East Sussex"),
    ("Southampton", "Hampshire"),
    ("Portsmouth", "Hampshire"),
    ("Plymouth", "Devon"),
    ("Exeter", "Devon"),
    ("Norwich", "Norfolk"),
    ("Ipswich", "Suffolk"),
    ("Reading", "Berkshire"),
    ("Milton Keynes", "Buckinghamshire"),
    ("Luton", "Bedfordshire"),
    ("Chelmsford", "Essex"),
    ("Canterbury", "Kent"),
    ("Maidstone", "Kent"),
    ("Guildford", "Surrey"),
    ("Woking", "Surrey"),
    ("Swindon", "Wiltshire"),
    ("Gloucester", "Gloucestershire"),
    ("Worcester", "Worcestershire"),
    ("Hereford", "Herefordshire"),
    ("Chester", "Cheshire"),
    ("Preston", "Lancashire"),
    ("Blackpool", "Lancashire"),
    ("Carlisle", "Cumbria"),
    ("Durham", "County Durham"),
    ("Sunderland", "Tyne and Wear"),
    ("Aberdeen", "Scotland"),
    ("Edinburgh", "Scotland"),
    ("Glasgow", "Scotland"),
    ("Dundee", "Scotland"),
    ("Cardiff", "Wales"),
    ("Swansea", "Wales"),
    ("Newport", "Wales"),
    ("Belfast", "Northern Ireland"),
    ("Derry", "Northern Ireland")]
PREFIXES = ["Downtown", "Uptown", "Riverside", "Westside", "Eastgate", "Northpoint", "Lakeside"]
STORE_TYPES = ["Supermarket", "Express", "Hypermarket", "Neighborhood"]
FIRST = ["Priya", "James", "Maria", "Chen",  "Lucas", "Sofia",  "Emma", "Raj"]
LAST = ["Smith", "Garcia", "Wang", "Brown", "Rossi", "Jones", "Patel"]


def manager():
    return f"{random.choice(FIRST)} {random.choice(LAST)}"


def make_record(n, ts):
    city, state = random.choice(LOCATIONS)
    opened = ts.date() - timedelta(days=random.randint(0 if n > 25 else 365, 15 * 365))
    return {
        "store_id": f"Store_{n}",
        "store_name": f"{random.choice(PREFIXES)} Market #{n}",
        "city": city,
        "state": state,
        "store_type": random.choice(STORE_TYPES),
        "manager_name": manager(),
        "opened_date": opened.isoformat(),
        "is_open": True,
        "updated_at": fmt_ts(ts),
    }


def mutate_record(rec, ts):
    r = random.random()
    if r < 0.6:
        rec["manager_name"] = manager()
    elif r < 0.9:
        rec["store_type"] = random.choice([t for t in STORE_TYPES if t != rec["store_type"]])
    else:
        rec["is_open"] = not rec["is_open"]           # closed or reopened
    rec["updated_at"] = fmt_ts(ts)
    return rec


if __name__ == "__main__":
    run_daily_master_feed("store", "store_id", "Store_",
                          make_record, mutate_record, __doc__)
