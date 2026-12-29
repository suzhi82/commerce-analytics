"""Data quality rules for commerce events (orders and product views).

The rules live here as plain Python functions first, so they can be unit
tested without Spark and reused by any engine. The Spark job applies the
same rules at scale: records that break them go to the quarantine table
with their issue codes, counted in the quality report -- never silently
dropped.

A record is quarantined when:
  - event_id, user_id, category or channel is missing
  - event_type is not one we know (order_created / product_view)
  - an order has non-positive quantity or amount
  - event_time cannot be parsed
Product views legitimately have no amount, so amount/quantity rules only
apply to orders. Duplicates are not "invalid" -- they are deduplicated by
event_id in the cleansed layer and counted separately.
"""

from datetime import datetime

REQUIRED_FIELDS = ("event_id", "user_id", "category", "channel")
KNOWN_EVENT_TYPES = ("order_created", "product_view")


def validate_event(event: dict) -> list:
    """Return a list of issue codes; empty list means the event is clean."""
    issues = []
    for field in REQUIRED_FIELDS:
        if not event.get(field):
            issues.append(f"missing_{field}")

    event_type = event.get("event_type")
    if event_type not in KNOWN_EVENT_TYPES:
        issues.append("unknown_event_type")
    elif event_type == "order_created":
        quantity = event.get("quantity")
        if not isinstance(quantity, int) or quantity <= 0:
            issues.append("invalid_quantity")
        amount = event.get("amount")
        if not isinstance(amount, (int, float)) or amount <= 0:
            issues.append("invalid_amount")

    try:
        datetime.strptime(event.get("event_time", ""), "%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, TypeError):
        issues.append("invalid_event_time")

    return issues


def summarise(events) -> dict:
    """Count issue codes over an iterable of event dicts (pure Python)."""
    counts = {"total": 0, "clean": 0}
    seen_ids = set()
    duplicates = 0
    for event in events:
        counts["total"] += 1
        event_id = event.get("event_id")
        if event_id in seen_ids:
            duplicates += 1
        seen_ids.add(event_id)
        issues = validate_event(event)
        if not issues:
            counts["clean"] += 1
        for issue in issues:
            counts[issue] = counts.get(issue, 0) + 1
    counts["duplicates"] = duplicates
    return counts
