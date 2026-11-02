"""Write sparkov_sample.csv: 1,000 synthetic rows in the Sparkov column layout.

No real dataset rows go into git. The sample has about 1% fraud, a few rows out of time
order, and one burst of 7 transactions in a minute on one card, so B's velocity rule has
something to fire on.
"""

import csv
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path

HEADER = [
    "",
    "trans_date_trans_time",
    "cc_num",
    "merchant",
    "category",
    "amt",
    "first",
    "last",
    "gender",
    "street",
    "city",
    "state",
    "zip",
    "lat",
    "long",
    "city_pop",
    "job",
    "dob",
    "trans_num",
    "unix_time",
    "merch_lat",
    "merch_long",
    "is_fraud",
]
CATEGORIES = [
    "grocery_pos",
    "gas_transport",
    "home",
    "shopping_pos",
    "shopping_net",
    "kids_pets",
    "entertainment",
    "food_dining",
    "personal_care",
    "health_fitness",
    "misc_pos",
    "misc_net",
    "grocery_net",
    "travel",
]


def main() -> None:
    rng = random.Random(12)
    cards = [
        (str(rng.randrange(10**15, 10**16)), rng.uniform(30, 47), rng.uniform(-120, -75)) for _ in range(50)
    ]
    t = datetime(2019, 1, 1, 0, 0, 18)
    rows = []
    for i in range(1000):
        burst = 500 <= i < 507  # velocity burst on card 0
        t += timedelta(seconds=8 if burst else rng.randint(5, 90))
        cc, lat, lon = cards[0] if burst else cards[rng.randrange(len(cards))]
        when = t - timedelta(seconds=30) if i % 200 == 199 else t  # a few late rows
        rows.append(
            [
                i,
                when.strftime("%Y-%m-%d %H:%M:%S"),
                cc,
                f"fraud_Merchant {rng.randrange(200)}",
                rng.choice(CATEGORIES),
                f"{rng.lognormvariate(3.5, 1.0):.2f}",
                "Jane",
                "Doe",
                "F",
                "1 Example St",
                "Springfield",
                "IL",
                "62701",
                f"{lat:.4f}",
                f"{lon:.4f}",
                "1000",
                "Tester",
                "1980-01-01",
                uuid.UUID(int=rng.getrandbits(128)).hex,
                int(when.timestamp()),
                f"{lat + rng.uniform(-1, 1):.6f}",
                f"{lon + rng.uniform(-1, 1):.6f}",
                "1" if rng.random() < 0.01 else "0",
            ]
        )
    out = Path(__file__).with_name("sparkov_sample.csv")
    with out.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        w.writerows(rows)
    print(f"wrote {len(rows)} rows to {out}")


if __name__ == "__main__":
    main()
