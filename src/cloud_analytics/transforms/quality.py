"""Declarative data-quality rules with quarantine.

A rule is a boolean Column that must be TRUE for a valid record. Rules with
action="quarantine" block the record (it goes to quarantine/<table> with the
list of failed rules); action="flag" keeps the record and sets a `dq_<rule>` flag.
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rule:
    name: str
    check: Column           # TRUE when the record satisfies the rule
    action: str = "quarantine"  # quarantine | flag
    description: str = ""


def apply_rules(df: DataFrame, rules: list[Rule]) -> tuple[DataFrame, DataFrame]:
    """Returns (valid, quarantine). Quarantine keeps every column plus `dq_failed_rules`
    and `dq_checked_at` so samples are auditable."""
    blocking = [r for r in rules if r.action == "quarantine"]
    flags = [r for r in rules if r.action == "flag"]
    failed = F.array_compact(F.array(*[
        F.when(~F.coalesce(r.check, F.lit(False)), F.lit(r.name)) for r in blocking
    ])) if blocking else F.array().cast("array<string>")
    tagged = df.withColumn("dq_failed_rules", failed)
    for r in flags:
        tagged = tagged.withColumn(f"dq_{r.name}", ~F.coalesce(r.check, F.lit(False)))
    is_valid = F.size("dq_failed_rules") == 0
    valid = tagged.filter(is_valid).drop("dq_failed_rules")
    quarantine = tagged.filter(~is_valid).withColumn("dq_checked_at", F.current_timestamp())
    return valid, quarantine


def rule_report(quarantine: DataFrame, rules: list[Rule], total: int, table: str) -> list[dict]:
    """Failure counts per rule (a record can fail several rules)."""
    counts = {r["rule"]: r["n"] for r in (
        quarantine.select(F.explode("dq_failed_rules").alias("rule")).groupBy("rule").agg(F.count("*").alias("n"))
        .collect())}
    report = []
    for r in rules:
        if r.action != "quarantine":
            continue
        n = int(counts.get(r.name, 0))
        report.append({"table": table, "rule": r.name, "action": r.action, "description": r.description,
                       "failed": n, "checked": total, "fail_rate": round(n / total, 5) if total else 0.0})
    return report


def flag_report(valid: DataFrame, rules: list[Rule], table: str) -> list[dict]:
    flags = [r for r in rules if r.action == "flag"]
    if not flags:
        return []
    row = valid.agg(*[F.sum(F.col(f"dq_{r.name}").cast("int")).alias(r.name) for r in flags],
                    F.count("*").alias("_n")).collect()[0]
    return [{"table": table, "rule": r.name, "action": "flag", "description": r.description,
             "failed": int(row[r.name] or 0), "checked": int(row["_n"]),
             "fail_rate": round((row[r.name] or 0) / row["_n"], 5) if row["_n"] else 0.0} for r in flags]
