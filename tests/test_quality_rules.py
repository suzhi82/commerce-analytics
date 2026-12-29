"""Unit tests for the pure-Python quality rules and generator.

Run with:  pytest tests/
No Spark or Flink installation needed -- that is the point of keeping the
rules engine-independent.
"""

import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "spark-batch"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "data-generator"))

from data_quality import summarise, validate_event  # noqa: E402
from generate_events import generate  # noqa: E402

CLEAN = {
    "event_id": "abc", "user_id": "user_00001", "category": "sports",
    "quantity": 2, "amount": 99.5, "event_time": "2026-12-27T10:00:00Z",
}


def test_clean_event_passes():
    assert validate_event(CLEAN) == []


def test_missing_fields_are_flagged():
    assert "missing_user_id" in validate_event(dict(CLEAN, user_id=None))
    assert "missing_category" in validate_event(dict(CLEAN, category=None))
    assert "missing_event_id" in validate_event(dict(CLEAN, event_id=""))


def test_invalid_amount_and_quantity():
    assert "invalid_amount" in validate_event(dict(CLEAN, amount=-5))
    assert "invalid_amount" in validate_event(dict(CLEAN, amount=None))
    assert "invalid_quantity" in validate_event(dict(CLEAN, quantity=0))


def test_invalid_event_time():
    assert "invalid_event_time" in validate_event(
        dict(CLEAN, event_time="not-a-date"))


def test_summarise_counts_duplicates_and_issues():
    events = [CLEAN, dict(CLEAN), dict(CLEAN, event_id="def", amount=-1)]
    report = summarise(events)
    assert report["total"] == 3
    assert report["duplicates"] == 1
    assert report["invalid_amount"] == 1
    assert report["clean"] == 2


def test_generator_injects_dirty_data():
    start = datetime(2026, 12, 27, tzinfo=timezone.utc)
    events = generate(5000, start, span_hours=24, seed=7)
    report = summarise(events)
    assert report["total"] > 5000               # duplicates + late events
    assert report["duplicates"] > 0
    assert report["clean"] < report["total"]    # some records are dirty
    assert report["clean"] > report["total"] * 0.9  # but most are clean
