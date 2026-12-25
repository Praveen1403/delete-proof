"""Make fake customers and tickets and load them into Postgres. Same seed, same data."""

import itertools
import random

import psycopg

from app import config

FIRST = ["Aster", "Briar", "Cedar", "Delta", "Ember", "Fable", "Garnet", "Harbor", "Indigo", "Juniper",
         "Kestrel", "Linden", "Marlow", "Nimbus", "Onyx", "Pippin", "Quill", "Rowan", "Sable", "Tansy"]
LAST = ["Fakewell", "Testford", "Mockridge", "Samplar", "Dummett", "Placeholt", "Synthby", "Specimen",
        "Exemplar", "Notreal"]
PRODUCTS = ["router", "billing portal", "mobile app", "smart thermostat", "backup plan", "laptop dock"]
ISSUES = ["keeps disconnecting every few minutes", "charged me twice this month",
          "crashes right after sign-in", "stopped syncing my settings", "arrived with a cracked case",
          "will not accept my discount code", "is far slower than last week"]
FIXES = ["We reset the account and it works now.", "A refund was issued.", "A replacement was shipped.",
         "An engineer is still looking into it.", "Updating to the latest version fixed it."]


def generate(n_customers=200, n_tickets=1000, seed=7):
    """Return (customers, tickets) as lists of tuples in table column order."""
    rng = random.Random(seed)
    names = [f"{f} {l}" for f, l in itertools.product(FIRST, LAST)]
    rng.shuffle(names)
    customers = [
        # 555-0100..0199 is reserved for fiction, so vary the area code
        (f"CUST-{i + 1:04d}", name, f"{name.lower().replace(' ', '.')}@example.com",
         f"+1-{200 + i // 100}-555-01{i % 100:02d}")
        for i, name in enumerate(names[:n_customers])
    ]
    tickets = []
    for t in range(1, n_tickets + 1):
        # the first pass gives every customer a ticket
        owner = customers[t - 1] if t <= n_customers else rng.choice(customers)
        cid, name, email, phone = owner
        product = rng.choice(PRODUCTS)
        order = f"ORD-{10000 + t}"
        body = [f"Hello, my {product} {rng.choice(ISSUES)}. The order number is {order}."]
        # every 8th ticket names somebody else: these must be redacted, not deleted, later
        if t % 8 == 0:
            other = rng.choice([c for c in customers if c != owner])
            body.append(f"My neighbour {other[1]} had the same problem and suggested I write to you.")
        if t % 3 == 0:
            body.append(f"Please call me on {phone} or write to {email}.")
        body.append(f"Agent note: {rng.choice(FIXES)}")
        body.append(f"Regards, {name} ({cid})")
        tickets.append((t, cid, f"{product.capitalize()} problem, order {order}", " ".join(body)))
    return customers, tickets


def main():
    customers, tickets = generate()
    with psycopg.connect(config.PG_DSN) as conn, conn.cursor() as cur:
        if cur.execute("SELECT count(*) FROM customers").fetchone()[0]:
            print("Postgres already has data; run `make reset` to start over.")
            return
        cur.executemany("INSERT INTO customers VALUES (%s, %s, %s, %s)", customers)
        cur.executemany("INSERT INTO tickets VALUES (%s, %s, %s, %s)", tickets)
    print(f"loaded {len(customers)} customers and {len(tickets)} tickets")


if __name__ == "__main__":
    main()
