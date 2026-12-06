"""Parquet write helpers with file-count control (ADR-006)."""
from __future__ import annotations

import shutil
from pathlib import Path

from pyspark.sql import DataFrame


def write_parquet(df: DataFrame, path: str, partition_by: list[str] | None = None, mode: str = "overwrite") -> None:
    """Writes exactly one file per partition directory (hash repartition on the
    partition columns), or a single file for unpartitioned (small) tables.

    With `spark.sql.sources.partitionOverwriteMode=dynamic` (set in spark.py), "overwrite"
    only replaces the partitions present in `df`, which makes re-runs idempotent and
    leaves other dates untouched.
    """
    partition_by = partition_by or []
    if partition_by:
        df.repartition(*partition_by).write.mode(mode).partitionBy(*partition_by).parquet(path)
    else:
        df.coalesce(1).write.mode(mode).parquet(path)


def replace_dataset(df: DataFrame, path: str, partition_by: list[str] | None = None) -> None:
    """Full replace of a dataset that may be read by `df` itself (e.g. SCD2 merge):
    write to a staging dir first, then swap. Local/Drive filesystem only."""
    staging = path.rstrip("/") + "__staging"
    shutil.rmtree(staging, ignore_errors=True)
    write_parquet(df, staging, partition_by)
    shutil.rmtree(path, ignore_errors=True)
    Path(staging).rename(path)


def exists(path: str) -> bool:
    p = Path(path)
    return p.exists() and any(p.rglob("*.parquet"))
