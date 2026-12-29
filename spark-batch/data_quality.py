"""Data quality rules for order events.

The rules live here as plain Python functions first, so they can be unit
tested without Spark and reused by any engine. The Spark job applies the
same rules at scale and writes a small quality report.

A record is rejected (kept out of the marts, counted in the report) when:
  - event_id, user_id or category is missing
  - quantity is not a positive integer
  - amount is missing or not positive
  - event_time cannot be parsed
Duplicates are not "invalid" -- they are deduplicated by event_id in the
ETL and counted separately in the report.
"""

from datetime import datetime

REQUIRED_FIELDS = ("event_id", "user_id", "category")


def validate_event(event: dict) -> list:
    """Return a list of issue codes; empty list means the event is clean."""
    issues = []
    for field in REQUIRED_FIELDS:
        if not event.get(field):
            issues.append(f"missing_{field}")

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
