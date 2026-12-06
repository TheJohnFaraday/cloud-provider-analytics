"""Structured Streaming: usage_events_stream/*.jsonl -> Bronze (+ speed layer).

Three queries share the same file source (ADR-007, ADR-008, ADR-009):
  1. bronze   : explicit schema -> watermark(event_ts) -> dropDuplicatesWithinWatermark(event_id)
                -> Parquet file sink partitioned by event_date (exactly-once via checkpoint).
  2. invalid  : records without event_id or with an unparseable timestamp -> quarantine Parquet.
  3. speed    : same dedup + 1h tumbling window per (org_id, service) -> foreachBatch upsert into
                Cassandra (org_service_usage_hourly). Update mode + upsert keeps it idempotent.
Trigger availableNow drains every pending file and stops, so the demo is reproducible;
the same code runs continuously with processingTime trigger.
Events arriving later than the watermark are dropped here (counted in the progress
metrics) and recovered by the batch reconciliation job (Lambda batch layer).
"""
from __future__ import annotations

import json

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..config import Settings
from ..logging_utils import get_logger, log_event
from ..metadata import RunContext
from ..schemas import USAGE_EVENT_SCHEMA, USAGE_EVENT_TYPES
from ..serving import cassandra
from ..transforms.cleaning import clean_str, normalize_service, safe_timestamp, typed_cast

log = get_logger("bronze_stream")


def parse_events(raw: DataFrame) -> DataFrame:
    """Typed Bronze projection shared by the stream and the batch reconciliation."""
    typed = typed_cast(raw.withColumnRenamed("timestamp", "event_ts_raw"), USAGE_EVENT_TYPES,
                       passthrough=["source_file"])
    return (typed
            .withColumn("event_ts", safe_timestamp("event_ts_raw"))
            .withColumn("event_date", F.to_date("event_ts"))
            .withColumn("ingest_ts", F.current_timestamp()))


def _valid_key(df: DataFrame):
    return F.col("event_id").isNotNull() & F.col("event_ts").isNotNull()


def read_stream(spark: SparkSession, settings: Settings) -> DataFrame:
    src = str(settings.path("landing") / "usage_events_stream")
    return (spark.readStream
            .schema(USAGE_EVENT_SCHEMA)
            .option("maxFilesPerTrigger", settings.section("streaming")["max_files_per_trigger"])
            .json(src)
            .withColumn("source_file", F.col("_metadata.file_name")))


def _speed_layer_writer(settings: Settings):
    keyspace = settings.keyspace
    cols = ["org_id", "usage_date", "window_start", "service", "events", "cost_usd", "requests",
            "updated_at"]

    def write(batch_df: DataFrame, batch_id: int) -> None:
        out = (batch_df
               .select(F.col("org_id"), F.to_date(F.col("window.start")).alias("usage_date"),
                       F.col("window.start").alias("window_start"), "service", "events", "cost_usd", "requests")
               .withColumn("updated_at", F.current_timestamp()))
        n = cassandra.upsert_dataframe(out, keyspace, "org_service_usage_hourly", cols, partitions=2)
        log_event(log, "speed layer batch upserted", batch_id=batch_id, rows=n)

    return write


def run(spark: SparkSession, settings: Settings) -> dict:
    cfg = settings.section("streaming")
    spark.conf.set("spark.sql.streaming.numRecentProgressUpdates", "1000")
    with RunContext(settings, "bronze_stream") as ctx:
        ctx.add_input(str(settings.path("landing") / "usage_events_stream"))
        events = parse_events(read_stream(spark, settings))

        deduped = (events.filter(_valid_key(events))
                   .withWatermark("event_ts", cfg["watermark"])
                   .dropDuplicatesWithinWatermark(["event_id"]))

        bronze_path = settings.zone("bronze", "usage_events")
        q_bronze = (deduped.repartition("event_date").writeStream
                    .queryName("bronze_usage_events")
                    .format("parquet")
                    .option("path", bronze_path)
                    .option("checkpointLocation", settings.checkpoint("bronze_usage_events"))
                    .partitionBy("event_date")
                    .outputMode("append")
                    .trigger(availableNow=True)
                    .start())

        quarantine_path = settings.zone("quarantine", "usage_events_stream")
        q_invalid = (events.filter(~_valid_key(events))
                     .withColumn("dq_failed_rules", F.array_compact(F.array(
                         F.when(F.col("event_id").isNull(), F.lit("event_id_not_null")),
                         F.when(F.col("event_ts").isNull(), F.lit("event_ts_parseable")))))
                     .coalesce(1)
                     .writeStream.queryName("quarantine_usage_events")
                     .format("parquet")
                     .option("path", quarantine_path)
                     .option("checkpointLocation", settings.checkpoint("quarantine_usage_events"))
                     .outputMode("append")
                     .trigger(availableNow=True)
                     .start())

        queries = [q_bronze, q_invalid]
        if cfg.get("speed_layer_enabled", True):
            cassandra.create_schema(settings)
            min_cost = settings.section("quality")["min_cost_increment"]
            hourly = (deduped
                      .withColumn("service", normalize_service("service"))
                      .filter(F.col("service").isNotNull() & (F.col("cost_usd_increment") >= min_cost))
                      .groupBy(F.window("event_ts", cfg["window"]), "org_id", "service")
                      .agg(F.count("*").alias("events"),
                           F.round(F.sum("cost_usd_increment"), 6).alias("cost_usd"),
                           F.sum(F.when(clean_str("metric") == "requests", F.col("value"))).alias("requests")))
            q_speed = (hourly.writeStream.queryName("speed_usage_hourly")
                       .outputMode("update")
                       .foreachBatch(_speed_layer_writer(settings))
                       .option("checkpointLocation", settings.checkpoint("speed_usage_hourly"))
                       .trigger(availableNow=True)
                       .start())
            queries.append(q_speed)

        for q in queries:
            q.awaitTermination()
            if q.exception():
                raise RuntimeError(f"query {q.name} failed: {q.exception()}")

        summary = {q.name: _progress_summary(q) for q in queries}
        _dump_progress(settings, queries, summary)
        for name, s in summary.items():
            ctx.metric(name, s)
            log_event(log, "stream query finished", query=name, **s)
        # The file sink does not report numOutputRows; count what the sink log exposes.
        bronze_rows = spark.read.parquet(bronze_path).count()
        quarantine_rows = spark.read.parquet(quarantine_path).count()
        summary["bronze_usage_events"]["rows_in_sink"] = bronze_rows
        summary["quarantine_usage_events"]["rows_in_sink"] = quarantine_rows
        ctx.add_output("bronze.usage_events", bronze_path, rows=bronze_rows)
        ctx.add_output("quarantine.usage_events_stream", quarantine_path, rows=quarantine_rows)
    return summary


def _progress_summary(q) -> dict:
    progress = q.recentProgress
    dropped = 0
    state_rows = 0
    for p in progress:
        for op in p.get("stateOperators", []):
            dropped += op.get("numRowsDroppedByWatermark", 0)
            state_rows = op.get("numRowsTotal", state_rows)
    return {
        "micro_batches": len([p for p in progress if p.get("numInputRows", 0) > 0]),
        "input_rows": sum(p.get("numInputRows", 0) for p in progress),
        "rows_dropped_by_watermark": dropped,
        "state_rows_last": state_rows,
        "last_watermark": (progress[-1].get("eventTime", {}) or {}).get("watermark") if progress else None,
    }


def _dump_progress(settings: Settings, queries, summary: dict) -> None:
    """A re-run over a complete checkpoint reads nothing; its progress goes to a
    `_noop` file so it does not overwrite the evidence of the run that did the work."""
    out = settings.path("evidence") / "streaming"
    out.mkdir(parents=True, exist_ok=True)
    for q in queries:
        suffix = "" if summary[q.name]["input_rows"] > 0 else "_noop"
        (out / f"progress_{q.name}{suffix}.json").write_text(json.dumps(q.recentProgress, indent=1, default=str))
        (out / f"summary_{q.name}{suffix}.json").write_text(json.dumps(summary[q.name], indent=1, default=str))
