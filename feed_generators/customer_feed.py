"""
Customer feed: runs once a day.
Output: /Volumes/de_prod/dbx_landing_prod/landing/json_customer_feed_1/

Record:
{
  "customer_id": "Cust_42",
  "first_name": "Maria",
  "last_name": "Garcia",
  "email": "maria.garcia42@example.com",
  "phone": "+1-512-555-0142",
  "city": "Austin",
  "state": "TX",
  "loyalty_tier": "Gold",
  "signup_date": "2023-05-17",
  "updated_at": "2026-12-09 06:00:00"
}
Daily changes: address moves, loyalty tier changes, email changes. These
suit SCD Type 2 practice.
"""
import random
from datetime import timedelta

from feed_common import fmt_ts, run_daily_master_feed

FIRST = ["Maria", "James", "Priya", "Chen", "Aisha", "Lucas", "Sofia", "Omar", "Emma", "Raj",
         "Noah", "Olivia", "Liam", "Ava", "Mateo", "Zara", "Ethan", "Mia", "Arjun", "Grace"]
LAST = ["Garcia", "Smith", "Shah", "Wang", "Khan", "Brown", "Rossi", "Ali", "Jones", "Patel",
        "Kim", "Nguyen", "Lopez", "Miller", "Davis", "Silva", "Ito", "Basu", "Cohen", "Moore"]
LOCATIONS = [("Austin", "TX"), ("Dallas", "TX"), ("Seattle", "WA"), ("Denver", "CO"),
             ("Chicago", "IL"), ("Boston", "MA"), ("Phoenix", "AZ"), ("Atlanta", "GA"),
             ("Portland", "OR"), ("Miami", "FL"), ("San Diego", "CA"), ("Nashville", "TN")]
TIERS = ["Bronze", "Silver", "Gold", "Platinum"]
DOMAINS = ["example.com", "mail.example.org", "inbox.example.net"]


def make_record(n, ts):
    first, last = random.choice(FIRST), random.choice(LAST)
    city, state = random.choice(LOCATIONS)
    signup = ts.date() - timedelta(days=random.randint(0 if n > 2000 else 30, 6 * 365))
    return {
        "customer_id": f"Cust_{n}",
        "first_name": first,
        "last_name": last,
        "email": f"{first.lower()}.{last.lower()}{n}@{random.choice(DOMAINS)}",
        "phone": f"+1-{random.randint(200, 999)}-555-{random.randint(0, 9999):04d}",
        "city": city,
        "state": state,
        "loyalty_tier": random.choices(TIERS, weights=[50, 30, 15, 5])[0],
        "signup_date": signup.isoformat(),
        "updated_at": fmt_ts(ts),
    }


def mutate_record(rec, ts):
    r = random.random()
    if r < 0.4:
        rec["city"], rec["state"] = random.choice(LOCATIONS)       # moved
    elif r < 0.8:
        rec["loyalty_tier"] = random.choice([t for t in TIERS if t != rec["loyalty_tier"]])
    else:
        n = rec["customer_id"].split("_", 1)[1]
        rec["email"] = (f"{rec['first_name'].lower()}.{rec['last_name'].lower()}{n}"
                        f"@{random.choice(DOMAINS)}")
    rec["updated_at"] = fmt_ts(ts)
    return rec


if __name__ == "__main__":
    run_daily_master_feed("customer", "customer_id", "Cust_",
                          make_record, mutate_record, __doc__)
