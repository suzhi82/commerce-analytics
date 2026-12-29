#!/usr/bin/env python3
"""Flink streaming job: real-time GMV by category in 5-minute windows.

Same event schema as the Spark batch job. Events are keyed by category
and aggregated over tumbling event-time windows. A bounded-out-of-orderness
watermark (2 minutes) lets slightly late events still land in their
window; events later than that are counted on a side output instead of
being silently dropped or corrupting a closed window.

Two source modes:
  --source file   replay a JSON-lines file locally (no Kafka needed;
                  this is how the sample output in the README was made)
  --source kafka  consume the `order-events` topic (see docker-compose.yml;
                  needs the Flink Kafka connector jar on the classpath)

Usage:
    python realtime_gmv.py --source file --input ../data/events.json
"""

import argparse
import json
from datetime import datetime, timezone

from pyflink.common import Duration, Time, Types, WatermarkStrategy
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import OutputTag, StreamExecutionEnvironment
from pyflink.datastream.functions import AggregateFunction, ProcessWindowFunction
from pyflink.datastream.window import TumblingEventTimeWindows

ALLOWED_LATENESS_MINUTES = 2
WINDOW_MINUTES = 5


def parse_event(line: str):
    """Return a tuple, or None for records the stream must skip.

    The stream applies the same validity rules as the batch job
    (see spark-batch/data_quality.py): a real-time number that includes
    null categories or negative amounts is worse than no number.
    """
    try:
        e = json.loads(line)
        if e.get("event_type") != "order_created":
            return None  # product views feed conversion, not GMV
        if not e.get("category") or not e.get("user_id"):
            return None
        if not isinstance(e.get("amount"), (int, float)) or e["amount"] <= 0:
            return None
        ts = datetime.strptime(e["event_time"], "%Y-%m-%dT%H:%M:%SZ")
        ts = ts.replace(tzinfo=timezone.utc)
        return (e["category"], float(e["amount"]), int(ts.timestamp() * 1000))
    except (ValueError, KeyError, TypeError):
        return None


class EventTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value[2]  # event_time in epoch millis


class GmvAggregate(AggregateFunction):
    """Accumulator: (order_count, gmv)."""

    def create_accumulator(self):
        return (0, 0.0)

    def add(self, value, acc):
        return (acc[0] + 1, acc[1] + value[1])

    def get_result(self, acc):
        return acc

    def merge(self, a, b):
        return (a[0] + b[0], a[1] + b[1])


class FormatWindow(ProcessWindowFunction):
    def process(self, key, context, aggregates):
        count, gmv = next(iter(aggregates))
        start = datetime.fromtimestamp(context.window().start / 1000,
                                       tz=timezone.utc)
        yield (f"window={start:%Y-%m-%d %H:%M}Z category={key} "
               f"orders={count} gmv_usd={gmv:.2f}")


def build_stream(env, lines):
    events = (env.from_collection(lines, type_info=Types.STRING())
              .map(parse_event,
                   output_type=Types.TUPLE([Types.STRING(), Types.DOUBLE(),
                                            Types.LONG()]))
              .filter(lambda e: e is not None))

    watermark = (WatermarkStrategy
                 .for_bounded_out_of_orderness(
                     Duration.of_minutes(ALLOWED_LATENESS_MINUTES))
                 .with_timestamp_assigner(EventTimestampAssigner()))
    late_tag = OutputTag("late-events",
                         Types.TUPLE([Types.STRING(), Types.DOUBLE(),
                                      Types.LONG()]))

    windowed = (events.assign_timestamps_and_watermarks(watermark)
                .key_by(lambda e: e[0], key_type=Types.STRING())
                .window(TumblingEventTimeWindows.of(
                    Time.minutes(WINDOW_MINUTES)))
                .side_output_late_data(late_tag)
                .aggregate(GmvAggregate(), FormatWindow(),
                           accumulator_type=Types.TUPLE([Types.INT(),
                                                         Types.DOUBLE()]),
                           output_type=Types.STRING()))
    return windowed, windowed.get_side_output(late_tag)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=["file", "kafka"], default="file")
    parser.add_argument("--input", default="data/events.json")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="order-events")
    args = parser.parse_args()

    if args.source == "file":
        # Local mini-cluster in this process: no separate Flink cluster
        # needed to replay a file and check the windowing logic.
        from pyflink.common import Configuration
        config = Configuration()
        config.set_string("execution.target", "local")
        env = StreamExecutionEnvironment.get_execution_environment(config)
    else:
        env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)  # sample scale; raise for production throughput

    if args.source == "file":
        with open(args.input, encoding="utf-8") as fh:
            lines = [line.strip() for line in fh if line.strip()]
        results, late = build_stream(env, lines)
        results.print()
        late.map(lambda e: f"LATE category={e[0]} amount={e[1]:.2f}",
                 output_type=Types.STRING()).print()
        env.execute("realtime-gmv-file-replay")
    else:
        # Kafka path: requires flink-sql-connector-kafka jar, e.g.
        #   --jar /path/to/flink-sql-connector-kafka-3.x.jar
        # Kept explicit so the dependency is visible, not magic.
        from pyflink.datastream.connectors.kafka import (
            KafkaOffsetsInitializer, KafkaRecordDeserializationSchema,
            KafkaSource)
        from pyflink.common.serialization import SimpleStringSchema

        source = (KafkaSource.builder()
                  .set_bootstrap_servers(args.bootstrap)
                  .set_topics(args.topic)
                  .set_group_id("realtime-gmv")
                  .set_starting_offsets(KafkaOffsetsInitializer.earliest())
                  .set_value_only_deserializer(SimpleStringSchema())
                  .build())
        from pyflink.common import WatermarkStrategy as WS
        lines = env.from_source(source, WS.no_watermarks(), "kafka-orders")
        # Reuse the same windowing logic on the Kafka stream.
        events = (lines.map(parse_event,
                            output_type=Types.TUPLE([Types.STRING(),
                                                     Types.DOUBLE(),
                                                     Types.LONG()]))
                  .filter(lambda e: e is not None))
        watermark = (WatermarkStrategy
                     .for_bounded_out_of_orderness(
                         Duration.of_minutes(ALLOWED_LATENESS_MINUTES))
                     .with_timestamp_assigner(EventTimestampAssigner()))
        (events.assign_timestamps_and_watermarks(watermark)
         .key_by(lambda e: e[0], key_type=Types.STRING())
         .window(TumblingEventTimeWindows.of(Time.minutes(WINDOW_MINUTES)))
         .aggregate(GmvAggregate(), FormatWindow(),
                    accumulator_type=Types.TUPLE([Types.INT(), Types.DOUBLE()]),
                    output_type=Types.STRING())
         .print())
        env.execute("realtime-gmv-kafka")


if __name__ == "__main__":
    main()
