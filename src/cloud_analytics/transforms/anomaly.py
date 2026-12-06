"""Cost anomaly scoring on daily cost per (org_id, service) (ADR-011).

Baseline: trailing median of the previous `trailing_days` observations (the current
day is excluded, so a spike cannot hide itself). Each day is expressed as
log_ratio = ln((cost + eps) / (baseline + eps)), which removes level shifts (new
resources, plan changes, trend) and makes series of different size comparable.
Three scores over the log_ratio series of each (org, service) are kept so they
can be compared against the injected ground truth:
  - robust z (MAD): 0.6745 * (lr - median(lr)) / MAD(lr)   threshold from config (3.5 is the Iglewicz & Hoaglin default)
  - classic z-score: (lr - mean) / std                       threshold 3
  - percentile: lr >= p99 of the series
Only cost increases are flagged. `is_anomaly` uses the configured method.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

KEYS = ["org_id", "service"]
EPS_USD = 0.001


def score_daily_costs(daily: DataFrame, value_col: str = "daily_cost_usd", *, mad_threshold: float = 3.5,
                      zscore_threshold: float = 3.0, percentile: float = 0.99, min_history_days: int = 7,
                      trailing_days: int = 14, method: str = "mad") -> DataFrame:
    x = F.col(value_col)
    trailing = Window.partitionBy(*KEYS).orderBy("usage_date").rowsBetween(-trailing_days, -1)
    series = Window.partitionBy(*KEYS)
    lr = F.col("log_ratio")

    scored = (daily
              .withColumn("history_days", F.count(x).over(trailing))
              .withColumn("baseline_median", F.percentile_approx(x, 0.5, 10000).over(trailing))
              .withColumn("log_ratio", F.when(F.col("baseline_median").isNotNull(),
                                              F.log((F.greatest(x, F.lit(0.0)) + EPS_USD)
                                                    / (F.greatest("baseline_median", F.lit(0.0)) + EPS_USD)))))
    scored = (scored
              .withColumn("lr_median", F.percentile_approx(lr, 0.5, 10000).over(series))
              .withColumn("lr_mean", F.avg(lr).over(series))
              .withColumn("lr_std", F.stddev_samp(lr).over(series))
              .withColumn("lr_p_high", F.percentile_approx(lr, percentile, 10000).over(series)))
    scored = scored.withColumn("_abs_dev", F.abs(lr - F.col("lr_median")))
    scored = (scored.withColumn("lr_mad", F.percentile_approx("_abs_dev", 0.5, 10000).over(series))
              # MAD == 0 (flat series): fall back to 1.253314 * mean absolute deviation,
              # the consistent estimator for normal data, so the score stays finite.
              .withColumn("_mean_ad", F.avg("_abs_dev").over(series) * 1.253314)
              .drop("_abs_dev"))
    denom = F.when(F.col("lr_mad") > 0, F.col("lr_mad")).otherwise(F.col("_mean_ad"))
    scored = (scored
              .withColumn("robust_z", F.when(denom > 0, F.round(0.6745 * (lr - F.col("lr_median")) / denom, 4))
                          .when(lr.isNotNull(), F.lit(0.0)))
              .withColumn("zscore", F.when(F.col("lr_std") > 0,
                                           F.round((lr - F.col("lr_mean")) / F.col("lr_std"), 4)))
              .drop("_mean_ad"))
    enough = F.col("history_days") >= min_history_days
    scored = (scored
              .withColumn("flag_mad", enough & (F.coalesce("robust_z", F.lit(0.0)) > mad_threshold))
              .withColumn("flag_zscore", enough & (F.coalesce("zscore", F.lit(0.0)) > zscore_threshold))
              .withColumn("flag_percentile", enough & (lr > 0) & (lr >= F.col("lr_p_high"))))
    chosen = {"mad": "flag_mad", "zscore": "flag_zscore", "percentile": "flag_percentile"}[method]
    score = {"mad": "robust_z", "zscore": "zscore", "percentile": "robust_z"}[method]
    return (scored
            .withColumn("is_anomaly", F.coalesce(F.col(chosen), F.lit(False)))
            .withColumn("anomaly_score", F.col(score))
            .withColumn("anomaly_method", F.lit(method))
            .withColumn("expected_cost_usd", F.round("baseline_median", 6))
            .withColumn("cost_delta_usd", F.round(x - F.col("baseline_median"), 6)))


def evaluate(scored: DataFrame, truth: DataFrame, flag_col: str) -> dict:
    """Precision/recall/F1 of a flag column against labelled (org_id, service, usage_date)."""
    t = truth.select("org_id", "service", "usage_date").distinct().withColumn("_label", F.lit(True))
    j = (scored.join(t, ["org_id", "service", "usage_date"], "left").fillna({"_label": False})
         .withColumn("_pred", F.coalesce(F.col(flag_col), F.lit(False))))
    row = j.agg(
        F.sum((F.col("_pred") & F.col("_label")).cast("int")).alias("tp"),
        F.sum((F.col("_pred") & ~F.col("_label")).cast("int")).alias("fp"),
        F.sum((~F.col("_pred") & F.col("_label")).cast("int")).alias("fn"),
        F.sum((~F.col("_pred") & ~F.col("_label")).cast("int")).alias("tn"),
    ).collect()[0]
    tp, fp, fn, tn = (int(row[k] or 0) for k in ("tp", "fp", "fn", "tn"))
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": round(precision, 4),
            "recall": round(recall, 4), "f1": round(f1, 4)}
