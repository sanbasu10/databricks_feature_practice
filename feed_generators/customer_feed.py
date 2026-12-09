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

FIRST = [
    "Oliver", "George", "Harry", "Jack", "Charlie", "Thomas", "William", "Noah", "Oscar", "James",
    "Olivia", "Amelia", "Isla", "Ava", "Emily", "Sophia", "Grace", "Lily", "Mia", "Ella",
    "Muhammad", "Leo", "Arthur", "Henry", "Freddie", "Alfie", "Archie", "Theo", "Ethan", "Lucas",
    "Charlotte", "Isabella", "Poppy", "Florence", "Evie", "Sienna", "Daisy", "Alice", "Ruby", "Ivy",
    "Yash", "Christopher", "Jacob", "Daniel", "William", "James", "Ethan", "Alexander", "Michael",
    "Benjamin", "Daniel", "Logan", "Gabriel", "Jackson", "Jackson", "Priya", "Arjun", "Zara", "Hannah", "Daniel", "Benjamin", "Jacob", "Mason"
]

LAST = [
    "Smith", "Jones", "Taylor", "Brown", "Williams", "Wilson", "Johnson", "Davies", "Patel", "Robinson",
    "Wright", "Thompson", "Evans", "Walker", "White", "Roberts", "Green", "Hall", "Wood", "Jackson",
    "Clarke", "Harris", "Lewis", "Martin", "Lee", "Turner", "Hill", "Cooper", "Ward", "Morris",
    "Moore", "Clark", "King", "Baker", "Harrison", "Morgan", "Allen", "James", "Scott", "Phillips",
    "Basu", "Sharma", "Ramamurthy", "John", "Singh", "Murphy", "Kelly", "Campbell", "Mitchell", "Parker"
]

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
    ("Derry", "Northern Ireland")
]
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
