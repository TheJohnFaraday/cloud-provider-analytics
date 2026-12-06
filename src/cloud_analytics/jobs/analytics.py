"""Analytics/ML component: cost-anomaly detector evaluation (ADR-011).

The official dataset has no anomaly labels, so the detector is evaluated by
controlled injection: `injected_spikes` (org, service, day) cells of the real Gold
daily series are multiplied by x3-x10, the series are re-scored, and each method is
measured on recovering them. Days already flagged on the untouched data are real
anomalies, not false positives, so they are excluded from the FP count.
The injected copy only lives in memory; Gold is never modified.
"""
from __future__ import annotations

import json
import random

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from ..config import Settings
from ..io import replace_dataset
from ..logging_utils import get_logger, log_event
from ..metadata import RunContext
from ..transforms.anomaly import evaluate, score_daily_costs

log = get_logger("analytics")
FLAGS = {"mad": "flag_mad", "zscore": "flag_zscore", "percentile": "flag_percentile"}


def pick_injections(daily, n: int, seed: int, min_history: int) -> list[tuple]:
    """Deterministic choice of cells to perturb: only days with enough history so
    every method has a baseline; hashing with the seed avoids partition-dependent RNG."""
    w = Window.partitionBy("org_id", "service").orderBy("usage_date")
    candidates = (daily.withColumn("_n", F.row_number().over(w)).filter(F.col("_n") > min_history + 1)
                  .withColumn("_h", F.sha2(F.concat_ws("|", F.lit(seed), "org_id", "service", "usage_date"), 256))
                  .orderBy("_h").limit(n).select("org_id", "service", "usage_date").collect())
    rng = random.Random(seed)
    return [(r.org_id, r.service, r.usage_date, round(rng.uniform(3.0, 10.0), 2)) for r in candidates]


def run(spark: SparkSession, settings: Settings) -> dict:
    an = settings.section("anomaly")
    params = dict(mad_threshold=an["mad_threshold"], zscore_threshold=an["zscore_threshold"],
                  percentile=an["percentile"], min_history_days=an["min_history_days"],
                  trailing_days=an["trailing_days"])
    with RunContext(settings, "analytics_anomaly_eval") as ctx:
        daily_path = settings.zone("gold", "org_daily_usage_by_service")
        mart_path = settings.zone("gold", "cost_anomaly_mart")
        ctx.add_input(daily_path)
        ctx.add_input(mart_path)
        daily = spark.read.parquet(daily_path).select("org_id", "usage_date", "service", "daily_cost_usd").cache()
        baseline = spark.read.parquet(mart_path).select("org_id", "usage_date", "service", "robust_z", "history_days",
                                                        *FLAGS.values())

        injections = pick_injections(daily, an["injected_spikes"], an["injection_seed"], an["min_history_days"])
        labels = spark.createDataFrame(injections, "org_id string, service string, usage_date date, multiplier double")
        perturbed = (daily.join(F.broadcast(labels), ["org_id", "service", "usage_date"], "left")
                     .withColumn("daily_cost_usd", F.col("daily_cost_usd") * F.coalesce("multiplier", F.lit(1.0)))
                     .drop("multiplier"))
        scored = score_daily_costs(perturbed, **params).cache()
        pre_existing = baseline.select("org_id", "usage_date", "service",
                                       F.col("robust_z").alias("pre_robust_z"),
                                       F.col("history_days").alias("pre_history_days"),
                                       *[F.col(c).alias(f"pre_{c}") for c in FLAGS.values()])
        scored = scored.join(pre_existing, ["org_id", "usage_date", "service"], "left")

        def eval_flag(flag_expr):
            tmp = scored.withColumn("_f", flag_expr)
            return evaluate(tmp, labels, "_f")

        methods = {}
        for m, c in FLAGS.items():
            methods[m] = eval_flag(F.col(c) & ~F.coalesce(F.col(f"pre_{c}"), F.lit(False)))
            # Conservative view: every flag outside the injected cells counts as a false positive.
            methods[m]["precision_conservative"] = eval_flag(F.col(c))["precision"]

        total_days = daily.count()
        sweep = {}
        for t in (2.5, 3.0, 3.5, 4.0, 5.0, 7.0):
            flag_t = (F.col("history_days") >= an["min_history_days"]) & (F.coalesce("robust_z", F.lit(0.0)) > t)
            pre_t = ((F.col("pre_history_days") >= an["min_history_days"])
                     & (F.coalesce("pre_robust_z", F.lit(0.0)) > t))
            r = eval_flag(flag_t & ~F.coalesce(pre_t, F.lit(False)))
            r["precision_conservative"] = eval_flag(flag_t)["precision"]
            real_flagged = baseline.filter((F.col("history_days") >= an["min_history_days"])
                                           & (F.col("robust_z") > t)).count()
            r["real_days_flagged"] = real_flagged
            r["real_alert_rate"] = round(real_flagged / total_days, 5)
            sweep[str(t)] = r
        within = [(r["recall"], -float(t)) for t, r in sweep.items() if r["real_alert_rate"] <= an["alert_budget"]]
        recommended = -max(within)[1] if within else None
        if recommended is not None and recommended != float(an["mad_threshold"]):
            log_event(log, "configured mad_threshold differs from the alert-budget recommendation",
                      configured=an["mad_threshold"], recommended=recommended)
        chosen_flag = F.col(FLAGS[an["method"]]) & ~F.coalesce(F.col(f"pre_{FLAGS[an['method']]}"), F.lit(False))
        by_mult = (scored.join(F.broadcast(labels), ["org_id", "service", "usage_date"])
                   .withColumn("band", F.when(F.col("multiplier") < 5, "x3-x5")
                               .when(F.col("multiplier") < 7, "x5-x7").otherwise("x7-x10"))
                   .groupBy("band").agg(F.count("*").alias("injected"),
                                        F.sum(F.coalesce(chosen_flag, F.lit(False)).cast("int")).alias("detected"))
                   .orderBy("band").collect())
        recall_by_multiplier = {r.band: {"injected": r.injected, "detected": int(r.detected),
                                         "recall": round(r.detected / r.injected, 4)} for r in by_mult}

        real = spark.read.parquet(mart_path)
        real_summary = {
            "series_days_scored": real.count(),
            "series": real.select("org_id", "service").distinct().count(),
            "median_series_cv": round(daily.groupBy("org_id", "service")
                                      .agg((F.stddev("daily_cost_usd") / F.avg("daily_cost_usd")).alias("cv"))
                                      .agg(F.percentile_approx("cv", 0.5)).collect()[0][0], 4),
            "flagged_by_method": {m: real.filter(F.col(c)).count() for m, c in FLAGS.items()},
            "top_anomalies": [r.asDict() for r in real.filter("is_anomaly").orderBy(F.desc("anomaly_score"))
                              .select("org_id", "service", F.col("usage_date").cast("string").alias("usage_date"),
                                      F.round("daily_cost_usd", 2).alias("daily_cost_usd"),
                                      F.round("expected_cost_usd", 2).alias("expected_cost_usd"), "anomaly_score")
                              .limit(10).collect()],
        }
        result = {
            "chosen_method": an["method"],
            "thresholds": {"mad": an["mad_threshold"], "zscore": an["zscore_threshold"],
                           "percentile": an["percentile"]},
            "evaluation": ("controlled injection on real daily series (x3-x10); precision excludes days already "
                           "flagged on the untouched data, precision_conservative counts them as false positives"),
            "threshold_rule": "max recall with real_alert_rate <= alert_budget",
            "alert_budget": an["alert_budget"],
            "recommended_mad_threshold": recommended,
            "injected_spikes": len(injections),
            "injection_seed": an["injection_seed"],
            "methods": methods,
            "recall_by_multiplier": recall_by_multiplier,
            "mad_threshold_sweep": sweep,
            "real_data": real_summary,
        }
        rows = [(m, float(r["precision"]), float(r["recall"]), float(r["f1"]), r["tp"], r["fp"], r["fn"],
                 real_summary["flagged_by_method"][m]) for m, r in methods.items()]
        metrics_df = spark.createDataFrame(
            rows, "method string, precision double, recall double, f1 double, tp long, fp long, fn long, "
                  "real_days_flagged long").withColumn("is_chosen", F.col("method") == an["method"])
        out = settings.zone("gold", "anomaly_model_metrics")
        replace_dataset(metrics_df, out)
        ctx.add_output("gold.anomaly_model_metrics", out, rows=len(rows), sources=[daily_path, mart_path])
        ev = settings.path("evidence") / "analytics"
        ev.mkdir(parents=True, exist_ok=True)
        (ev / "anomaly_evaluation.json").write_text(json.dumps(result, indent=2, default=str))
        ctx.metric("evaluation", methods)
        log_event(log, "anomaly detector evaluated", **{m: r["f1"] for m, r in methods.items()})
    return result
