#!/usr/bin/env python3
"""Query the curated semantic layer.

Business users ask for a metric, a breakdown and a date range -- they do
not write SQL, and they cannot accidentally invent their own definition
of GMV. This tool reads the definition from metrics.yml, picks the
aggregated table that matches the requested dimension, generates the SQL
and (unless --dry-run) executes it with Spark over the aggregated layer.

Examples:
    python query_metrics.py --metric gmv --by channel
    python query_metrics.py --metric conversion_rate --by category \
        --from 2026-12-27 --to 2026-12-29
    python query_metrics.py --list
"""

import argparse
import os
import re
import sys

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_METRICS = os.path.join(HERE, "metrics.yml")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def load_metrics(path=DEFAULT_METRICS):
    with open(path, encoding="utf-8") as fh:
        doc = yaml.safe_load(fh)
    metrics = doc.get("metrics") or {}
    for name, spec in metrics.items():
        for field in ("description", "expression", "dimensions"):
            if field not in spec:
                raise ValueError(f"metric {name!r} is missing {field!r}")
    return metrics


def build_sql(metrics, metric, by=None, date_from=None, date_to=None):
    """Generate SQL for one metric query. Pure function, unit-tested.

    The dimension chooses the aggregated table: agg_daily_category or
    agg_daily_channel. Metric expressions come only from metrics.yml --
    user input selects among defined metrics, it never becomes SQL.
    """
    if metric not in metrics:
        raise ValueError(
            f"unknown metric {metric!r}; defined: {sorted(metrics)}")
    spec = metrics[metric]
    if by is not None and by not in spec["dimensions"]:
        raise ValueError(
            f"metric {metric!r} does not support dimension {by!r}; "
            f"supported: {spec['dimensions']}")
    for label, value in (("--from", date_from), ("--to", date_to)):
        if value is not None and not DATE_RE.match(value):
            raise ValueError(f"{label} must be YYYY-MM-DD, got {value!r}")

    table = f"agg_daily_{by}" if by else "agg_daily_category"
    select = f"{by}, " if by else ""
    where = []
    if date_from:
        where.append(f"event_date >= DATE '{date_from}'")
    if date_to:
        where.append(f"event_date <= DATE '{date_to}'")
    sql = f"SELECT {select}{spec['expression']} AS {metric} FROM {table}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    if by:
        sql += f" GROUP BY {by} ORDER BY {metric} DESC"
    return sql


def format_value(value, fmt):
    if value is None:
        return "-"
    if fmt == "currency_usd":
        return f"${value:,.2f}"
    if fmt == "percent":
        return f"{value * 100:.2f}%"
    return f"{int(value):,}"


def run_query(sql, lake_dir):
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("semantic-layer-query")
             .master("local[*]")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    for dimension in ("category", "channel"):
        path = os.path.join(lake_dir, "aggregated",
                            f"agg_daily_{dimension}")
        spark.read.parquet(path).createOrReplaceTempView(
            f"agg_daily_{dimension}")
    rows = spark.sql(sql).collect()  # aggregated result: a handful of rows
    spark.stop()
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metric")
    parser.add_argument("--by", choices=["category", "channel"])
    parser.add_argument("--from", dest="date_from")
    parser.add_argument("--to", dest="date_to")
    parser.add_argument("--lake", default="data/lake",
                        help="aggregated layer location")
    parser.add_argument("--list", action="store_true",
                        help="list defined metrics and exit")
    parser.add_argument("--dry-run", action="store_true",
                        help="print generated SQL without executing")
    args = parser.parse_args()

    metrics = load_metrics()
    if args.list:
        for name, spec in sorted(metrics.items()):
            print(f"{name:16} owner={spec.get('owner', '-')}")
            print(f"{'':16} {' '.join(spec['description'].split())}")
        return
    if not args.metric:
        parser.error("--metric is required (or use --list)")

    try:
        sql = build_sql(metrics, args.metric, args.by,
                        args.date_from, args.date_to)
    except ValueError as exc:
        sys.exit(f"error: {exc}")
    print(f"-- {args.metric}: "
          f"{' '.join(metrics[args.metric]['description'].split())}")
    print(sql)
    if args.dry_run:
        return

    rows = run_query(sql, args.lake)
    fmt = metrics[args.metric].get("format", "count")
    print()
    for row in rows:
        label = f"{args.by}={row[args.by]:14}" if args.by else "total"
        print(f"{label} {args.metric}="
              f"{format_value(row[args.metric], fmt)}")


if __name__ == "__main__":
    main()
