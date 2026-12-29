#!/usr/bin/env python3
"""Generate synthetic e-commerce order events as JSON lines.

The data is fully synthetic (random users, products and prices) so the
sample can be shared publicly. A small share of dirty records is injected
on purpose -- null fields, exact duplicates, invalid amounts and
out-of-order (late) events -- because a pipeline that only ever sees clean
data proves nothing. The Spark job must clean them, the quality checks
must catch them, and the Flink job must handle the late ones.

Usage:
    python generate_events.py --count 20000 --out ../data/events.json
"""

import argparse
import json
import random
import uuid
from datetime import datetime, timedelta, timezone

CHANNELS = ["web", "ios", "android", "mini_program"]
CHANNEL_WEIGHTS = [0.35, 0.25, 0.25, 0.15]

CATEGORIES = {
    "electronics": (50, 1200),
    "apparel": (15, 250),
    "home": (20, 600),
    "beauty": (8, 120),
    "sports": (25, 500),
}


def make_event(rng: random.Random, start: datetime, span_seconds: int) -> dict:
    category = rng.choice(list(CATEGORIES))
    low, high = CATEGORIES[category]
    quantity = rng.randint(1, 4)
    unit_price = round(rng.uniform(low, high), 2)
    event_time = start + timedelta(seconds=rng.randint(0, span_seconds))
    return {
        "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "event_type": "order_created",
        "user_id": f"user_{rng.randint(1, 5000):05d}",
        "product_id": f"prod_{rng.randint(1, 800):04d}",
        "category": category,
        "channel": rng.choices(CHANNELS, weights=CHANNEL_WEIGHTS)[0],
        "quantity": quantity,
        "unit_price": unit_price,
        "amount": round(quantity * unit_price, 2),
        "currency": "USD",
        "event_time": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def make_view(rng: random.Random, start: datetime, span_seconds: int) -> dict:
    """A product_view event: the denominator of conversion rate.

    Views carry no amount. A conversion metric defined only on orders
    would be meaningless, so the funnel starts here.
    """
    event = make_event(rng, start, span_seconds)
    event.update(event_type="product_view", quantity=0,
                 unit_price=None, amount=None)
    return event


def generate(count: int, start: datetime, span_hours: float, seed: int) -> list:
    rng = random.Random(seed)
    span_seconds = int(span_hours * 3600)
    events = [make_event(rng, start, span_seconds) for _ in range(count)]
    # Roughly three product views per order: a plausible funnel shape.
    events += [make_view(rng, start, span_seconds) for _ in range(count * 3)]
    events.sort(key=lambda e: e["event_time"])

    dirty = []
    for event in events:
        roll = rng.random()
        if roll < 0.01:
            event = dict(event, user_id=None)          # null key field
        elif roll < 0.015:
            event = dict(event, category=None)         # null dimension
        elif roll < 0.02 and event["amount"] is not None:
            event = dict(event, amount=-abs(event["amount"]))  # invalid amount
        elif roll < 0.025:
            event = dict(event, channel=None)          # null channel
        dirty.append(event)
        if rng.random() < 0.02:
            dirty.append(dict(event))                  # exact duplicate

    # Late events: real orders whose event_time is well behind the stream.
    # They are appended at the end, so a streaming job sees them out of order.
    for _ in range(max(10, count // 200)):
        late = make_event(rng, start, span_seconds // 4)
        dirty.append(late)
    return dirty


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=20000)
    parser.add_argument("--out", default="data/events.json")
    parser.add_argument("--start", default="2026-12-27T00:00:00Z",
                        help="first event time, ISO-8601 UTC")
    parser.add_argument("--span-hours", type=float, default=72,
                        help="events are spread over this many hours")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    start = datetime.strptime(args.start, "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=timezone.utc)
    events = generate(args.count, start, args.span_hours, args.seed)

    import os
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as fh:
        for event in events:
            fh.write(json.dumps(event) + "\n")
    print(f"wrote {len(events)} events to {args.out} "
          f"(including duplicates and late events)")


if __name__ == "__main__":
    main()
