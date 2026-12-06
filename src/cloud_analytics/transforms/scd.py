"""Slowly Changing Dimension type 2 merge (ADR-013).

Idempotent: merging the same snapshot twice yields the same dimension, because
unchanged rows are detected through a hash of the tracked attributes.
"""
from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

OPEN_END = date(9999, 12, 31)


def row_hash(cols: list[str]):
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in cols]), 256)


def scd2_merge(current: DataFrame | None, snapshot: DataFrame, key: str, tracked: list[str],
               effective_date: date) -> DataFrame:
    """`current` has the SCD2 columns (valid_from, valid_to, is_current, row_hash); `snapshot`
    has `key` + attributes. Returns the full new dimension."""
    snap = snapshot.withColumn("row_hash", row_hash(tracked))
    eff = F.lit(effective_date).cast("date")
    if current is None:
        return (snap.withColumn("valid_from", eff)
                .withColumn("valid_to", F.lit(OPEN_END).cast("date"))
                .withColumn("is_current", F.lit(True)))

    cols = snapshot.columns
    open_rows = current.filter("is_current")
    history = current.filter(~F.col("is_current"))

    joined = open_rows.alias("c").join(snap.alias("s"), key, "full_outer")
    c_hash, s_hash = F.col("c.row_hash"), F.col("s.row_hash")

    unchanged = joined.filter(c_hash.isNotNull() & (c_hash == s_hash)).select(
        key, *[F.col(f"c.{x}") for x in cols if x != key], "c.row_hash", "c.valid_from", "c.valid_to", "c.is_current")
    # Keys missing from the snapshot are kept open: masters are full extracts but a missing
    # row is treated as "not re-sent", never as a hard delete.
    missing = joined.filter(s_hash.isNull()).select(
        key, *[F.col(f"c.{x}") for x in cols if x != key], "c.row_hash", "c.valid_from", "c.valid_to", "c.is_current")
    changed = joined.filter(c_hash.isNotNull() & s_hash.isNotNull() & (c_hash != s_hash))
    closed = changed.select(
        key, *[F.col(f"c.{x}") for x in cols if x != key], "c.row_hash", "c.valid_from",
        F.date_sub(eff, 1).alias("valid_to"), F.lit(False).alias("is_current"))
    new_versions = joined.filter(s_hash.isNotNull() & (c_hash.isNull() | (c_hash != s_hash))).select(
        key, *[F.col(f"s.{x}") for x in cols if x != key], "s.row_hash", eff.alias("valid_from"),
        F.lit(OPEN_END).cast("date").alias("valid_to"), F.lit(True).alias("is_current"))

    out_cols = cols + ["row_hash", "valid_from", "valid_to", "is_current"]
    return (history.select(*out_cols).unionByName(unchanged.select(*out_cols))
            .unionByName(missing.select(*out_cols)).unionByName(closed.select(*out_cols))
            .unionByName(new_versions.select(*out_cols)))
