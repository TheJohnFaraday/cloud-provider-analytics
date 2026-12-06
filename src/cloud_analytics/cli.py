"""Command line entry point: `python -m cloud_analytics.cli <command>`.

    extract           official dataset zip -> data/landing (immutable) + integrity manifest
    verify-landing    checks Landing against data/source/landing_manifest.json
    profile           Landing profiling + event-time disorder (evidence/profiling)
    bronze-batch      CSV masters -> Bronze
    bronze-stream     JSONL events -> Bronze (+ speed layer to Cassandra)
    reconcile         late events recovered in batch -> Bronze backfill
    silver            Bronze -> Silver (+ quarantine)
    gold              Silver -> Gold marts
    analytics         anomaly detector evaluation
    load              Gold -> Cassandra/AstraDB
    queries           mandatory CQL queries -> evidence/queries
    report            evidence: inventory, catalog, DQ, lineage
    run-all           everything above, in order
    idempotency-check re-runs the pipeline and compares counts before/after
    clean             removes generated state (lake, checkpoints, metadata, ...)
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import uuid
from datetime import date

from .config import Settings, load_settings
from .logging_utils import get_logger, log_event, setup_logging

log = get_logger("cli")

PIPELINE = ["verify-landing", "bronze-batch", "bronze-stream", "reconcile", "silver", "gold", "analytics", "load", "queries",
            "report"]


def _spark(settings: Settings):
    from .spark import build_spark
    return build_spark(settings)


def run_step(step: str, settings: Settings, spark=None, ingest_date: date | None = None):
    from .jobs import (analytics, bronze_batch, bronze_reconcile, bronze_stream, gold, landing, profile, report,
                       serving_load, serving_queries, silver)
    if step == "extract":
        return landing.extract(settings)
    if step == "verify-landing":
        return landing.verify(settings)
    spark = spark or _spark(settings)
    steps = {
        "profile": lambda: profile.run(spark, settings),
        "bronze-batch": lambda: bronze_batch.run(spark, settings, ingest_date),
        "bronze-stream": lambda: bronze_stream.run(spark, settings),
        "reconcile": lambda: bronze_reconcile.run(spark, settings),
        "silver": lambda: silver.run(spark, settings),
        "gold": lambda: gold.run(spark, settings),
        "analytics": lambda: analytics.run(spark, settings),
        "load": lambda: serving_load.run(spark, settings),
        "queries": lambda: serving_queries.run(spark, settings),
        "report": lambda: report.run(spark, settings),
    }
    return steps[step]()


def run_all(settings: Settings, ingest_date: date | None) -> None:
    run_step("extract", settings)  # no-op if Landing already exists; always verifies integrity
    spark = _spark(settings)
    for step in PIPELINE:
        log_event(log, "step started", step=step)
        run_step(step, settings, spark, ingest_date)


def clean(settings: Settings, targets: list[str]) -> None:
    paths = {
        "lake": [settings.path("lake")],
        "checkpoints": [settings.path("checkpoints")],
        "meta": [settings.path("meta")],
        "landing": [settings.path("landing")],
        "logs": [settings.path("logs")],
    }
    if "all" in targets:
        targets = list(paths) + ["cassandra"]
    for t in targets:
        if t == "cassandra":
            from .serving import cassandra
            cluster, session = cassandra.connect(retries=2)
            try:
                if settings.serving_backend == "astra":
                    for row in session.execute(
                            "SELECT table_name FROM system_schema.tables WHERE keyspace_name = %s",
                            [settings.keyspace]):
                        session.execute(f"TRUNCATE {settings.keyspace}.{row.table_name}")
                else:
                    session.execute(f"DROP KEYSPACE IF EXISTS {settings.keyspace}", timeout=120)
            finally:
                cluster.shutdown()
            log_event(log, "serving state removed", keyspace=settings.keyspace)
            continue
        for p in paths[t]:
            shutil.rmtree(p, ignore_errors=True)
            log_event(log, "removed", path=str(p))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="cloud_analytics", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", help="alternative YAML config (default config/pipeline.yaml)")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ["extract", "profile"] + PIPELINE:
        p = sub.add_parser(name)
        if name == "bronze-batch":
            p.add_argument("--ingest-date", type=date.fromisoformat, help="snapshot date (default: today)")
    p = sub.add_parser("run-all")
    p.add_argument("--ingest-date", type=date.fromisoformat)
    p = sub.add_parser("idempotency-check")
    p.add_argument("--ingest-date", type=date.fromisoformat)
    p = sub.add_parser("clean")
    p.add_argument("targets", nargs="+", choices=["lake", "checkpoints", "meta", "landing", "logs", "cassandra",
                                                  "all"])
    args = parser.parse_args(argv)

    settings = load_settings(args.config)
    setup_logging(settings.path("logs"))
    os.environ.setdefault("CPA_RUN_ID", uuid.uuid4().hex[:12])
    log_event(log, "command started", command=args.command, run_id=os.environ["CPA_RUN_ID"])
    try:
        if args.command == "run-all":
            run_all(settings, args.ingest_date)
        elif args.command == "idempotency-check":
            from .jobs import idempotency
            result = idempotency.run(settings, lambda spark: {s: run_step(s, settings, spark, args.ingest_date)
                                                              for s in PIPELINE[1:-2]})
            print(json.dumps(result["verdict"], indent=2))
        elif args.command == "clean":
            clean(settings, args.targets)
        else:
            result = run_step(args.command, settings, ingest_date=getattr(args, "ingest_date", None))
            if isinstance(result, (dict, list)):
                print(json.dumps(result, indent=2, default=str))
    except Exception as exc:
        log.exception("command failed", extra={"extra_fields": {"command": args.command, "error": str(exc)}})
        return 1
    log_event(log, "command finished", command=args.command)
    return 0


if __name__ == "__main__":
    sys.exit(main())
