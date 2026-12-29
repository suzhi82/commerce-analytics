#!/usr/bin/env python3
"""Spark batch ETL: raw order events -> layered Parquet -> daily sales mart.

Layers (the same pattern used in production lakehouses, at sample scale):
  raw      events exactly as received, partitioned by event date
  staging  deduplicated by event_id, invalid records removed
  marts    daily sales by category, ready for BI / dashboards

Invalid records are not silently dropped: they are counted by rule and
written to a quality report (see data_quality.py for the rules).

Usage:
    spark-submit etl_daily_sales.py --input ../data/events.json --output ../data/lake
    # or locally:  python etl_daily_sales.py --input ... --output ...
"""

import argparse
import json
import os
import sys

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="data/events.json")
    parser.add_argument("--output", default="data/lake")
    args = parser.parse_args()

    spark = (SparkSession.builder
             .appName("commerce-analytics-daily-sales")
             .master("local[*]")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = spark.read.json(args.input)
    raw = raw.withColumn("event_date", F.to_date("event_time"))
    raw.write.mode("overwrite").partitionBy("event_date").parquet(
        os.path.join(args.output, "raw"))

    # Quality report on the raw layer. Counts are computed with Spark
    # aggregations (never collect the raw data to the driver); the rules
    # mirror data_quality.validate_event, which is unit-tested in Python.
    total = raw.count()
    agg = raw.agg(
        F.countDistinct("event_id").alias("distinct_ids"),
        F.sum(F.col("user_id").isNull().cast("int")).alias("missing_user_id"),
        F.sum(F.col("category").isNull().cast("int")).alias("missing_category"),
        F.sum((F.col("amount") <= 0).cast("int")).alias("invalid_amount"),
        F.sum((F.col("quantity") <= 0).cast("int")).alias("invalid_quantity"),
        F.sum(F.col("event_date").isNull().cast("int")).alias("invalid_event_time"),
        F.sum((F.col("user_id").isNotNull() & F.col("category").isNotNull()
               & (F.col("quantity") > 0) & (F.col("amount") > 0)
               & F.col("event_date").isNotNull()).cast("int")).alias("clean"),
    ).first().asDict()
    report = {"total": total,
              "duplicates": total - agg.pop("distinct_ids"), **agg}

    # Staging: dedupe by event_id, then drop records that break the rules.
    staging = (raw.dropDuplicates(["event_id"])
               .filter(F.col("user_id").isNotNull()
                       & F.col("category").isNotNull()
                       & (F.col("quantity") > 0)
                       & (F.col("amount") > 0)
                       & F.col("event_date").isNotNull()))
    staging.write.mode("overwrite").partitionBy("event_date").parquet(
        os.path.join(args.output, "staging"))

    # Mart: one row per day and category.
    mart = (staging.groupBy("event_date", "category")
            .agg(F.count("*").alias("orders"),
                 F.sum("quantity").alias("units_sold"),
                 F.round(F.sum("amount"), 2).alias("revenue_usd"),
                 F.countDistinct("user_id").alias("buyers"))
            .orderBy("event_date", "category"))
    mart.write.mode("overwrite").parquet(os.path.join(args.output, "marts",
                                                      "daily_sales"))

    print("=== data quality report (raw layer) ===")
    for key in sorted(report):
        print(f"{key:>20}: {report[key]}")
    print(f"{'staging rows':>20}: {staging.count()}")
    print("\n=== mart: daily_sales ===")
    mart.show(50, truncate=False)
    print("revenue check (USD):",
          mart.agg(F.round(F.sum("revenue_usd"), 2)).first()[0])

    with open(os.path.join(args.output, "quality_report.json"), "w") as fh:
        json.dump(report, fh, indent=2)
    spark.stop()


if __name__ == "__main__":
    main()
