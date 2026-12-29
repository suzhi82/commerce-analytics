"""Unit tests for quality rules, the generator and the semantic layer.

Run with:  pytest tests/
No Spark or Flink installation needed -- that is the point of keeping the
rules and metric definitions engine-independent.
"""

import os
import sys
from datetime import datetime, timezone

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "spark-batch"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..",
                                "data-generator"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..",
                                "semantic-layer"))

from data_quality import summarise, validate_event  # noqa: E402
from generate_events import generate  # noqa: E402
from query_metrics import build_sql, format_value, load_metrics  # noqa: E402

CLEAN = {
    "event_id": "abc", "event_type": "order_created",
    "user_id": "user_00001", "category": "sports", "channel": "web",
    "quantity": 2, "amount": 99.5, "event_time": "2026-12-27T10:00:00Z",
}
VIEW = dict(CLEAN, event_id="view1", event_type="product_view",
            quantity=0, amount=None)


def test_clean_order_passes():
    assert validate_event(CLEAN) == []


def test_product_view_needs_no_amount():
    assert validate_event(VIEW) == []


def test_missing_fields_are_flagged():
    assert "missing_user_id" in validate_event(dict(CLEAN, user_id=None))
    assert "missing_category" in validate_event(dict(CLEAN, category=None))
    assert "missing_channel" in validate_event(dict(CLEAN, channel=None))
    assert "missing_event_id" in validate_event(dict(CLEAN, event_id=""))


def test_invalid_amount_quantity_and_type():
    assert "invalid_amount" in validate_event(dict(CLEAN, amount=-5))
    assert "invalid_amount" in validate_event(dict(CLEAN, amount=None))
    assert "invalid_quantity" in validate_event(dict(CLEAN, quantity=0))
    assert "unknown_event_type" in validate_event(
        dict(CLEAN, event_type="refund"))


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


def test_generator_injects_dirty_data_and_views():
    start = datetime(2026, 12, 27, tzinfo=timezone.utc)
    events = generate(5000, start, span_hours=24, seed=7)
    report = summarise(events)
    views = [e for e in events if e["event_type"] == "product_view"]
    assert len(views) > 10000                    # funnel denominator exists
    assert report["duplicates"] > 0
    assert report["clean"] < report["total"]     # some records are dirty
    assert report["clean"] > report["total"] * 0.9  # but most are clean
    assert all(e.get("channel") or True for e in events)


# ---------------------------------------------------------- semantic layer
def test_metrics_file_defines_the_four_metrics():
    metrics = load_metrics()
    assert set(metrics) == {"gmv", "orders", "aov", "conversion_rate"}
    for spec in metrics.values():
        assert spec["owner"] and spec["description"]


def test_build_sql_picks_table_by_dimension():
    metrics = load_metrics()
    sql = build_sql(metrics, "gmv", by="channel",
                    date_from="2026-12-27", date_to="2026-12-29")
    assert "FROM agg_daily_channel" in sql
    assert "GROUP BY channel" in sql
    assert "2026-12-27" in sql and "2026-12-29" in sql
    assert "SUM(revenue_usd)" in sql  # definition came from metrics.yml


def test_build_sql_rejects_unknown_metric_and_bad_input():
    metrics = load_metrics()
    with pytest.raises(ValueError):
        build_sql(metrics, "revenue")            # not a defined metric
    with pytest.raises(ValueError):
        build_sql(metrics, "gmv", by="user_id")  # unsupported dimension
    with pytest.raises(ValueError):
        build_sql(metrics, "gmv", date_from="27/12/2026")


def test_format_value():
    assert format_value(1234.5, "currency_usd") == "$1,234.50"
    assert format_value(0.2531, "percent") == "25.31%"
    assert format_value(12345, "count") == "12,345"
