#!/usr/bin/env python3
"""Spark batch pipeline: Raw -> Cleansed -> Aggregated.

Each layer has one job, and each can be rebuilt from the layer above it:

  1. Raw        events landed exactly as received (the original JSON line
                is stored untouched), partitioned by event date. This is
                the replayable, auditable source of truth.
  2. Cleansed   parsed, deduplicated by event_id, types normalised,
                dimensions standardised. Records that break the quality
                rules go to a quarantine table with their issue codes --
                counted, never silently dropped. Trusted detail:
                one row per event.
  3. Aggregated precomputed daily summaries (by category, by channel):
                product views, orders, units, revenue, buyers.
                The curated semantic layer (../semantic-layer) defines
                business metrics on top of these tables.

Reconciliation invariant, printed at the end of every run:
    raw rows = cleansed rows + quarantined rows + duplicates removed

Usage:
    python etl_daily_sales.py --input ../data/events.json --output ../data/lake
"""

import argparse
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, LongType, StringType,
                               StructField, StructType)

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("user_id", StringType()),
    StructField("product_id", StringType()),
    StructField("category", StringType()),
    StructField("channel", StringType()),
    StructField("quantity", LongType()),
    StructField("unit_price", DoubleType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("event_time", StringType()),
])


# ---------------------------------------------------------------- Raw layer
def build_raw(spark, input_path, output_dir):
    """Land events byte-for-byte as received, partitioned by event date.

    The original JSON line is kept in `raw_payload`; nothing is parsed
    into columns yet, so no information can be lost by a schema change
    or a parsing bug. event_date is derived only for partitioning.
    """
    lines = spark.read.text(input_path).withColumnRenamed("value",
                                                          "raw_payload")
    raw = lines.withColumn(
        "event_date",
        F.to_date(F.get_json_object("raw_payload", "$.event_time")))
    raw.write.mode("overwrite").partitionBy("event_date").parquet(
        os.path.join(output_dir, "raw"))
    return raw


# ------------------------------------------------------------ Cleansed layer
def issue_codes():
    """Spark expression mirroring data_quality.validate_event.

    Returns an array of issue codes; empty array means clean. Keeping the
    rules in one named expression means quarantine and the quality report
    can never disagree about why a record was rejected.
    """
    is_order = F.col("event_type") == "order_created"
    checks = [
        (F.col("event_id").isNull() | (F.col("event_id") == ""),
         "missing_event_id"),
        (F.col("user_id").isNull() | (F.col("user_id") == ""),
         "missing_user_id"),
        (F.col("category").isNull() | (F.col("category") == ""),
         "missing_category"),
        (F.col("channel").isNull() | (F.col("channel") == ""),
         "missing_channel"),
        (~F.col("event_type").isin("order_created", "product_view"),
         "unknown_event_type"),
        (is_order & (F.col("quantity").isNull() | (F.col("quantity") <= 0)),
         "invalid_quantity"),
        (is_order & (F.col("amount").isNull() | (F.col("amount") <= 0)),
         "invalid_amount"),
        (F.col("event_date").isNull(), "invalid_event_time"),
    ]
    return F.array_compact(F.array(*[
        F.when(cond, F.lit(code)) for cond, code in checks]))


def build_cleansed(raw, output_dir):
    """Parse, standardise, dedupe; quarantine what breaks the rules."""
    parsed = (raw
              .withColumn("e", F.from_json("raw_payload", EVENT_SCHEMA))
              .select("raw_payload", "event_date", "e.*")
              # Standardise dimensions: one spelling, one case, no spaces.
              .withColumn("category", F.lower(F.trim("category")))
              .withColumn("channel", F.lower(F.trim("channel")))
              .withColumn("event_ts",
                          F.to_timestamp("event_time",
                                         "yyyy-MM-dd'T'HH:mm:ss'Z'"))
              .withColumn("issues", issue_codes()))

    total = parsed.count()
    deduped = parsed.dropDuplicates(["event_id"])
    duplicates_removed = total - deduped.count()

    cleansed = (deduped.filter(F.size("issues") == 0)
                .drop("raw_payload", "issues"))
    quarantine = (deduped.filter(F.size("issues") > 0)
                  .withColumn("issue_codes",
                              F.concat_ws(",", "issues"))
                  .select("event_id", "event_type", "event_date",
                          "issue_codes", "raw_payload"))

    cleansed.write.mode("overwrite").partitionBy("event_date").parquet(
        os.path.join(output_dir, "cleansed"))
    quarantine.write.mode("overwrite").partitionBy("event_date").parquet(
        os.path.join(output_dir, "quarantine"))
    return cleansed, quarantine, duplicates_removed


def quality_report(quarantine, total, cleansed_rows, duplicates_removed):
    """Counts by issue code, computed with Spark aggregations only."""
    by_code = (quarantine
               .withColumn("code", F.explode(F.split("issue_codes", ",")))
               .groupBy("code").count()
               .orderBy("code"))
    report = {"raw_total": total,
              "cleansed_rows": cleansed_rows,
              "quarantined_rows": quarantine.count(),
              "duplicates_removed": duplicates_removed}
    for row in by_code.collect():  # one row per rule, not raw data
        report[row["code"]] = row["count"]
    return report


# ---------------------------------------------------------- Aggregated layer
def aggregate_daily(cleansed, dimension):
    """Daily funnel summary by one dimension (category or channel)."""
    return (cleansed.groupBy("event_date", dimension)
            .agg(
                F.sum((F.col("event_type") == "product_view")
                      .cast("int")).alias("product_views"),
                F.sum((F.col("event_type") == "order_created")
                      .cast("int")).alias("orders"),
                F.sum(F.when(F.col("event_type") == "order_created",
                             F.col("quantity")).otherwise(0)
                      ).alias("units_sold"),
                F.round(F.sum(F.when(F.col("event_type") == "order_created",
                                     F.col("amount")).otherwise(0)), 2
                        ).alias("revenue_usd"),
                F.countDistinct(
                    F.when(F.col("event_type") == "order_created",
                           F.col("user_id"))).alias("buyers"),
            )
            .orderBy("event_date", dimension))


def build_aggregated(cleansed, output_dir):
    tables = {}
    for dimension in ("category", "channel"):
        table = aggregate_daily(cleansed, dimension)
        table.write.mode("overwrite").parquet(
            os.path.join(output_dir, "aggregated",
                         f"agg_daily_{dimension}"))
        tables[dimension] = table
    return tables


# ---------------------------------------------------------------------- main
def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="data/events.json")
    parser.add_argument("--output", default="data/lake")
    args = parser.parse_args()

    spark = (SparkSession.builder
             .appName("commerce-analytics-pipeline")
             .master("local[*]")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = build_raw(spark, args.input, args.output)
    raw_total = raw.count()
    print(f"raw rows: {raw_total}")

    cleansed, quarantine, duplicates = build_cleansed(raw, args.output)
    report = quality_report(quarantine, raw_total, cleansed.count(),
                            duplicates)
    print("\n=== data quality report ===")
    for key in sorted(report):
        print(f"{key:>22}: {report[key]}")
    reconciled = (report["cleansed_rows"] + report["quarantined_rows"]
                  + report["duplicates_removed"])
    print(f"{'reconciliation':>22}: raw {raw_total} = cleansed + "
          f"quarantine + duplicates = {reconciled} "
          f"({'OK' if reconciled == raw_total else 'MISMATCH'})")

    tables = build_aggregated(cleansed, args.output)
    for dimension, table in tables.items():
        print(f"\n=== aggregated: agg_daily_{dimension} ===")
        table.show(50, truncate=False)

    with open(os.path.join(args.output, "quality_report.json"), "w") as fh:
        json.dump(report, fh, indent=2)
    spark.stop()


if __name__ == "__main__":
    main()
