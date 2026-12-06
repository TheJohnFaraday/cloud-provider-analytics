"""Bronze -> Silver: normalization, quality rules + quarantine, v1/v2 compatibility,
enrichment joins, SCD2 for organizations and usage features.

Masters are read from their latest Bronze snapshot (max ingest_date). Small
dimensions are broadcast in joins (ADR-012). Every table publishes rule results
to data/_meta/dq/ and invalid records to quarantine/<table>.
"""
from __future__ import annotations

import json
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ..config import Settings
from ..io import exists, replace_dataset, write_parquet
from ..logging_utils import get_logger, log_event
from ..metadata import RunContext
from ..transforms.cleaning import (clean_str, normalize_label, normalize_month, normalize_plan, normalize_region,
                                   normalize_service, normalize_severity)
from ..transforms.quality import Rule, apply_rules, flag_report, rule_report
from ..transforms.scd import scd2_merge

log = get_logger("silver")

ORG_TRACKED = ["org_name", "industry", "hq_region", "plan_tier", "is_enterprise", "lifecycle_stage",
               "marketing_source"]


# ----------------------------------------------------------------- helpers
def latest_snapshot(spark: SparkSession, path: str) -> tuple[DataFrame, date]:
    df = spark.read.parquet(path)
    last = df.agg(F.max("ingest_date")).collect()[0][0]
    return df.filter(F.col("ingest_date") == F.lit(last)), last


def has_cast_error(col: str):
    return ~F.array_contains(F.col("_cast_errors"), col)


def keep_most_complete(df: DataFrame, key: str, order_cols: list | None = None) -> DataFrame:
    """Natural-key dedup: keep the row with fewer NULLs (then latest by order_cols)."""
    non_null = sum(F.when(F.col(c).isNotNull(), 1).otherwise(0) for c in df.columns)
    w = Window.partitionBy(key).orderBy(non_null.desc(), *(order_cols or []))
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


class SilverRun:
    """Collects quality results of every Silver table of one run."""

    def __init__(self, spark: SparkSession, settings: Settings, ctx: RunContext):
        self.spark, self.settings, self.ctx = spark, settings, ctx
        self.dq: list[dict] = []

    def publish(self, table: str, df: DataFrame, rules: list[Rule], sources: list[str],
                partition_by: list[str] | None = None, drop_cols: tuple = ("_cast_errors",),
                replace: bool = False) -> DataFrame:
        df = df.cache()
        total = df.count()
        valid, quarantine = apply_rules(df, rules)
        valid = valid.drop(*[c for c in drop_cols if c in valid.columns])
        out = self.settings.zone("silver", table)
        (replace_dataset if replace else write_parquet)(valid, out, partition_by)
        n_q = self.record_quality(table, valid, quarantine, rules, total, sources)
        self.ctx.add_output(f"silver.{table}", out, rows=total - n_q, sources=sources)
        log_event(log, "silver table published", table=table, input_rows=total, valid=total - n_q, quarantined=n_q)
        df.unpersist()
        return self.spark.read.parquet(out)

    def record_quality(self, table: str, valid: DataFrame, quarantine: DataFrame, rules: list[Rule],
                       total: int, sources: list[str]) -> int:
        """Persists quarantine/<table> (replaced each run) and the rule results; returns rows quarantined."""
        q_out = self.settings.zone("quarantine", table)
        quarantine = quarantine.cache()
        n_q = quarantine.count()
        if n_q:
            replace_dataset(quarantine, q_out)
            self.ctx.add_output(f"quarantine.{table}", q_out, rows=n_q, sources=sources)
        self.dq.extend(rule_report(quarantine, rules, total, table) + flag_report(valid, rules, table))
        return n_q

    def write_dq(self) -> None:
        meta = self.settings.path("meta") / "dq"
        meta.mkdir(parents=True, exist_ok=True)
        (meta / "silver_rules.json").write_text(json.dumps(self.dq, indent=2))


# ----------------------------------------------------------------- dimensions
def build_dim_orgs(run: SilverRun) -> DataFrame:
    s = run.settings
    snap, snap_date = latest_snapshot(run.spark, s.zone("bronze", "customers_orgs"))
    run.ctx.add_input(s.zone("bronze", "customers_orgs"))
    lo, hi = s.section("quality")["nps_range"]
    df = (snap.select(
        clean_str("org_id").alias("org_id"),
        clean_str("org_name").alias("org_name"),
        normalize_label("industry").alias("industry"),
        normalize_region("hq_region").alias("hq_region"),
        normalize_plan("plan_tier").alias("plan_tier"),
        "is_enterprise", "signup_date",
        clean_str("sales_rep").alias("sales_rep"),
        normalize_label("lifecycle_stage").alias("lifecycle_stage"),
        normalize_label("marketing_source").alias("marketing_source"),
        "nps_score", "_cast_errors")
        .withColumn("is_enterprise", F.coalesce("is_enterprise", F.col("plan_tier") == "enterprise")))
    df = (df.withColumn("nps_valid", F.col("nps_score").isNull() | F.col("nps_score").between(lo, hi))
          .withColumn("nps_score", F.when(F.col("nps_score").between(lo, hi), F.col("nps_score"))))
    rules = [
        Rule("org_id_not_null", F.col("org_id").isNotNull(), description="natural key present"),
        Rule("nps_in_range", F.col("nps_valid"), "flag", f"nps_score within [{lo},{hi}]; out of range is nulled"),
        Rule("plan_tier_known", F.col("plan_tier").isNotNull(), "flag", "plan tier maps to the catalogue"),
    ]
    df = df.cache()
    total = df.count()
    valid, quarantine = apply_rules(df, rules)
    src = [s.zone("bronze", "customers_orgs")]
    run.record_quality("dim_orgs", valid, quarantine, rules, total, src)
    snapshot = keep_most_complete(
        valid.drop("_cast_errors", "nps_valid", "dq_nps_in_range", "dq_plan_tier_known"), "org_id")

    dim_path = s.zone("silver", "dim_orgs")
    current = run.spark.read.parquet(dim_path).cache() if exists(dim_path) else None
    if current is not None:
        current.count()  # materialize before the path is replaced
    merged = scd2_merge(current, snapshot, "org_id", ORG_TRACKED, snap_date)
    replace_dataset(merged, dim_path)
    out = run.spark.read.parquet(dim_path)
    run.ctx.add_output("silver.dim_orgs", dim_path, rows=out.count(), sources=src,
                       scd2_effective_date=str(snap_date))
    return out


def build_dim_users(run: SilverRun, orgs: DataFrame) -> DataFrame:
    s = run.settings
    snap, _ = latest_snapshot(run.spark, s.zone("bronze", "users"))
    run.ctx.add_input(s.zone("bronze", "users"))
    email = F.lower(clean_str("email"))
    org_keys = orgs.filter("is_current").select("org_id", F.lit(True).alias("_org_found"))
    df = (snap.select(
        clean_str("user_id").alias("user_id"), clean_str("org_id").alias("org_id"),
        # PII: e-mail is pseudonymized with a salted SHA-256 and the raw value never leaves Bronze
        F.sha2(F.concat(F.lit(s.pii_salt), email), 256).alias("email_sha256"),
        F.regexp_extract(email, r"@(.+)$", 1).alias("email_domain"),
        normalize_label("role").alias("role"), "active", "created_at", "last_login", "_cast_errors")
        .join(F.broadcast(org_keys), "org_id", "left"))
    df = keep_most_complete(df, "user_id", [F.col("last_login").desc_nulls_last()])
    rules = [
        Rule("user_id_not_null", F.col("user_id").isNotNull()),
        Rule("org_id_exists", F.col("_org_found").isNotNull(), description="user belongs to a known org"),
    ]
    return run.publish("dim_users", df, rules, [s.zone("bronze", "users"), s.zone("silver", "dim_orgs")],
                       drop_cols=("_cast_errors", "_org_found"))


def build_dim_resources(run: SilverRun) -> DataFrame:
    s = run.settings
    snap, _ = latest_snapshot(run.spark, s.zone("bronze", "resources"))
    run.ctx.add_input(s.zone("bronze", "resources"))
    df = snap.select(
        clean_str("resource_id").alias("resource_id"), clean_str("org_id").alias("org_id"),
        normalize_service("service").alias("service"), normalize_region("region").alias("region"),
        "created_at", normalize_label("state").alias("state"),
        F.coalesce(F.from_json(clean_str("tags_json"), "array<string>"),
                   F.array().cast("array<string>")).alias("tags"), "_cast_errors")
    # tags arrive as a JSON list of "key:value" strings, e.g. ["env:prod", "pii:true"]
    tag = lambda key: F.element_at(F.filter("tags", lambda t: t.startswith(f"{key}:")), 1)  # noqa: E731
    df = (df.withColumn("tag_env", F.substring_index(tag("env"), ":", -1))
          .withColumn("tag_costcenter", F.substring_index(tag("costcenter"), ":", -1))
          .withColumn("is_pii_tagged", F.array_contains("tags", "pii:true")))
    df = keep_most_complete(df, "resource_id")
    rules = [
        Rule("resource_id_not_null", F.col("resource_id").isNotNull()),
        Rule("service_known", F.col("service").isNotNull(), description="service maps to the catalogue"),
        Rule("region_known", F.col("region").isNotNull(), "flag", "region maps to the catalogue"),
    ]
    return run.publish("dim_resources", df, rules, [s.zone("bronze", "resources")])


# ----------------------------------------------------------------- facts
def build_usage_events(run: SilverRun, orgs: DataFrame, resources: DataFrame) -> DataFrame:
    s = run.settings
    min_cost = s.section("quality")["min_cost_increment"]
    stream_path = s.zone("bronze", "usage_events")
    backfill_path = s.zone("bronze", "usage_events_backfill")
    run.ctx.add_input(stream_path)
    events = run.spark.read.parquet(stream_path).withColumn("recovered_by", F.lit(None).cast("string"))
    if exists(backfill_path):
        run.ctx.add_input(backfill_path)
        events = events.unionByName(run.spark.read.parquet(backfill_path), allowMissingColumns=True)

    # Global dedup by natural key: the stream only dedups inside the watermark horizon.
    w = Window.partitionBy("event_id").orderBy("ingest_ts", "source_file")
    events = events.withColumn("_rn", F.row_number().over(w))
    run.ctx.metric("usage_duplicates_removed_silver", events.filter("_rn > 1").count())
    events = events.filter("_rn = 1").drop("_rn")

    res = resources.select("resource_id", F.col("service").alias("_res_service"),
                           F.col("region").alias("_res_region"))
    org_cols = orgs.filter("is_current").select("org_id", "org_name", "plan_tier", "industry",
                                                F.lit(True).alias("_org_found"))
    metric = F.lower(clean_str("metric"))
    df = (events
          .withColumn("service", normalize_service("service"))
          .withColumn("region", normalize_region("region"))
          .join(F.broadcast(res), "resource_id", "left")
          .withColumn("service", F.coalesce("service", "_res_service"))
          .withColumn("region", F.coalesce("region", "_res_region"))
          .join(F.broadcast(org_cols), "org_id", "left")
          # schema compatibility v1/v2: a v1 record has no carbon/token fields -> NULL ("not measured"),
          # never 0; schema_version is inferred when the field itself is missing
          .withColumn("schema_version", F.coalesce(
              "schema_version", F.when(F.col("carbon_kg").isNotNull() | F.col("genai_tokens").isNotNull(), 2)
              .otherwise(1)))
          .withColumn("metric", metric)
          .withColumn("unit", clean_str("unit"))
          .withColumn("cost_usd", F.col("cost_usd_increment"))
          # features (ADR-014)
          .withColumn("requests", F.when(metric == "requests", F.col("value")))
          .withColumn("cpu_hours", F.when(metric == "cpu_hours", F.col("value")))
          .withColumn("storage_gb_hours", F.when(metric == "storage_gb_hours", F.col("value")))
          .withColumn("event_hour", F.hour("event_ts"))
          .withColumn("is_late_recovered", F.col("recovered_by").isNotNull()))
    rules = [
        Rule("event_id_not_null", F.col("event_id").isNotNull(), description="natural key present"),
        Rule("org_id_exists", F.col("_org_found").isNotNull(), description="org_id found in dim_orgs (current)"),
        Rule("service_known", F.col("service").isNotNull(), description="service normalized or derived from resource"),
        Rule("value_parseable", has_cast_error("value"), description="value castable to number"),
        Rule("unit_not_null_when_value", F.col("value").isNull() | F.col("unit").isNotNull(),
             description="unit must be present whenever value exists"),
        Rule("cost_not_null", F.col("cost_usd").isNotNull(), description="cost_usd_increment present and numeric"),
        Rule("cost_min_threshold", F.col("cost_usd") >= F.lit(min_cost),
             description=f"cost_usd_increment >= {min_cost}; lower values are a negative-cost anomaly"),
        Rule("schema_version_known", F.col("schema_version").isin(1, 2), description="schema_version in {1,2}"),
        Rule("region_known", F.col("region").isNotNull(), "flag", "region normalized or derived from resource"),
        Rule("value_present", F.col("value").isNotNull(), "flag",
             "measurement missing in source (null-like token); cost is still valid"),
        Rule("small_negative_cost", F.col("cost_usd") >= 0, "flag",
             "tolerated rounding adjustment in [-0.01, 0)"),
    ]
    cols = ["event_id", "event_ts", "event_date", "event_hour", "org_id", "org_name", "plan_tier", "industry",
            "resource_id", "service", "region", "metric", "value", "unit", "cost_usd", "requests", "cpu_hours",
            "storage_gb_hours", "genai_tokens", "carbon_kg", "schema_version", "is_late_recovered", "source_file",
            "ingest_ts", "_cast_errors", "_org_found"]
    sources = [stream_path] + ([backfill_path] if exists(backfill_path) else []) + [
        s.zone("silver", "dim_orgs"), s.zone("silver", "dim_resources")]
    return run.publish("usage_events", df.select(*cols), rules, sources, partition_by=["event_date"],
                       drop_cols=("_cast_errors", "_org_found"), replace=True)


def build_support_tickets(run: SilverRun, orgs: DataFrame) -> DataFrame:
    s = run.settings
    snap, _ = latest_snapshot(run.spark, s.zone("bronze", "support_tickets"))
    run.ctx.add_input(s.zone("bronze", "support_tickets"))
    lo, hi = s.section("quality")["csat_range"]
    sla = s.section("sla_hours")
    sla_map = F.create_map(*[F.lit(x) for kv in sla.items() for x in kv])
    as_of = snap.agg(F.max(F.greatest("created_at", "resolved_at"))).collect()[0][0]
    org_keys = orgs.filter("is_current").select("org_id", F.lit(True).alias("_org_found"))
    df = (snap.select(
        clean_str("ticket_id").alias("ticket_id"), clean_str("org_id").alias("org_id"),
        normalize_label("category").alias("category"), normalize_severity("severity").alias("severity"),
        "created_at", "resolved_at", "csat", F.col("sla_breached").alias("sla_breached_src"), "_cast_errors")
        .join(F.broadcast(org_keys), "org_id", "left")
        .withColumn("status", F.when(F.col("resolved_at").isNotNull(), "closed").otherwise("open"))
        .withColumn("created_date", F.to_date("created_at"))
        .withColumn("sla_target_hours", sla_map[F.col("severity")])
        # the source only has dates: resolution is measured in days
        .withColumn("resolution_days", F.datediff("resolved_at", "created_at"))
        .withColumn("_elapsed_hours", (F.unix_timestamp(F.coalesce("resolved_at", F.lit(as_of)))
                                       - F.unix_timestamp("created_at")) / 3600)
        # ADR-019: the source flag is complete and authoritative; the policy-based
        # recomputation is only a fallback when the flag is missing
        .withColumn("sla_breached", F.coalesce("sla_breached_src",
                                               F.col("_elapsed_hours") > F.col("sla_target_hours")))
        .withColumn("sla_source", F.when(F.col("sla_breached_src").isNotNull(), "source").otherwise("recomputed"))
        .withColumn("csat_valid", F.col("csat").isNull() | F.col("csat").between(lo, hi))
        .withColumn("csat", F.when(F.col("csat").between(lo, hi), F.col("csat")))
        .drop("_elapsed_hours", "sla_breached_src"))
    df = keep_most_complete(df, "ticket_id")
    rules = [
        Rule("ticket_id_not_null", F.col("ticket_id").isNotNull()),
        Rule("org_id_exists", F.col("_org_found").isNotNull()),
        Rule("severity_known", F.col("severity").isNotNull(), description="severity in low/medium/high/critical"),
        Rule("created_at_parseable", F.col("created_at").isNotNull()),
        Rule("resolved_after_created", F.col("resolved_at").isNull() | (F.col("resolved_at") >= F.col("created_at")),
             description="resolved_at >= created_at"),
        Rule("csat_in_range", F.col("csat_valid"), "flag", f"csat within [{lo},{hi}]; out of range is nulled"),
        Rule("sla_from_source", F.col("sla_source") == "source", "flag",
             "sla_breached missing in source, recomputed from SLA policy"),
    ]
    return run.publish("support_tickets", df, rules,
                       [s.zone("bronze", "support_tickets"), s.zone("silver", "dim_orgs")],
                       drop_cols=("_cast_errors", "_org_found", "csat_valid"))


def build_billing(run: SilverRun, orgs: DataFrame) -> DataFrame:
    s = run.settings
    snap, _ = latest_snapshot(run.spark, s.zone("bronze", "billing_monthly"))
    run.ctx.add_input(s.zone("bronze", "billing_monthly"))
    org_keys = orgs.filter("is_current").select("org_id", F.lit(True).alias("_org_found"))
    base = snap.select(
        clean_str("invoice_id").alias("invoice_id"), clean_str("org_id").alias("org_id"),
        normalize_month("month").alias("billing_month"), "subtotal", "credits", "taxes",
        F.upper(clean_str("currency")).alias("currency"), "exchange_rate_to_usd", "_cast_errors")
    # Fallback rate for invoices without one: average rate of the same currency and month
    fallback = (base.filter(F.col("exchange_rate_to_usd") > 0).groupBy("currency", "billing_month")
                .agg(F.avg("exchange_rate_to_usd").alias("fallback_rate")))
    df = (base.join(F.broadcast(fallback), ["currency", "billing_month"], "left")
          .join(F.broadcast(org_keys), "org_id", "left")
          # ADR-018: USD -> USD is 1 by definition; deviations in the source are noise
          .withColumn("fx_rate_to_usd", F.when(F.col("currency") == "USD", F.lit(1.0))
                      .otherwise(F.coalesce(F.when(F.col("exchange_rate_to_usd") > 0, F.col("exchange_rate_to_usd")),
                                            "fallback_rate")))
          .withColumn("fx_source", F.when(F.col("currency") == "USD", "usd_identity")
                      .when(F.col("exchange_rate_to_usd") > 0, "invoice")
                      .when(F.col("fallback_rate").isNotNull(), "currency_month_average"))
          .withColumn("fx_rate_overridden", (F.col("currency") == "USD") & F.col("exchange_rate_to_usd").isNotNull()
                      & (F.abs(F.col("exchange_rate_to_usd") - 1) > 1e-9))
          # A negative subtotal with non-negative taxes is a sign error (taxes are a fixed
          # share of |subtotal|), not a credit note: fixed and flagged instead of quarantined
          .withColumn("subtotal_sign_corrected", (F.col("subtotal") < 0) & (F.coalesce("taxes", F.lit(0.0)) >= 0))
          .withColumn("subtotal", F.when(F.col("subtotal_sign_corrected"), F.abs("subtotal"))
                      .otherwise(F.col("subtotal")))
          # credits arrive empty or with either sign; they always reduce revenue
          .withColumn("credits", F.abs(F.coalesce("credits", F.lit(0.0))))
          .withColumn("taxes_imputed", F.col("taxes").isNull())
          .withColumn("taxes", F.coalesce("taxes", F.lit(0.0)))
          .withColumn("subtotal_usd", F.round(F.col("subtotal") * F.col("fx_rate_to_usd"), 2))
          .withColumn("credits_usd", F.round(F.col("credits") * F.col("fx_rate_to_usd"), 2))
          .withColumn("taxes_usd", F.round(F.col("taxes") * F.col("fx_rate_to_usd"), 2))
          .withColumn("total_usd", F.round(F.col("subtotal_usd") - F.col("credits_usd") + F.col("taxes_usd"), 2)))
    df = keep_most_complete(df, "invoice_id")
    rules = [
        Rule("invoice_id_not_null", F.col("invoice_id").isNotNull()),
        Rule("org_id_exists", F.col("_org_found").isNotNull()),
        Rule("month_parseable", F.col("billing_month").isNotNull()),
        Rule("subtotal_non_negative", F.col("subtotal") >= 0, description="subtotal present and >= 0"),
        Rule("fx_available", F.col("fx_rate_to_usd") > 0, description="FX rate from invoice or currency/month average"),
        Rule("taxes_present", ~F.col("taxes_imputed"), "flag", "taxes missing in source, imputed as 0"),
        Rule("subtotal_sign_ok", ~F.col("subtotal_sign_corrected"), "flag",
             "negative subtotal with positive taxes: sign corrected"),
        Rule("usd_rate_is_one", ~F.col("fx_rate_overridden"), "flag",
             "USD invoice with exchange_rate_to_usd != 1 in source; forced to 1.0"),
    ]
    return run.publish("billing_monthly", df.drop("exchange_rate_to_usd", "fallback_rate"), rules,
                       [s.zone("bronze", "billing_monthly"), s.zone("silver", "dim_orgs")],
                       drop_cols=("_cast_errors", "_org_found"))


def build_nps(run: SilverRun, orgs: DataFrame) -> DataFrame:
    s = run.settings
    snap, _ = latest_snapshot(run.spark, s.zone("bronze", "nps_surveys"))
    run.ctx.add_input(s.zone("bronze", "nps_surveys"))
    lo, hi = s.section("quality")["nps_range"]
    org_keys = orgs.filter("is_current").select("org_id", F.lit(True).alias("_org_found"))
    df = (snap.select(clean_str("org_id").alias("org_id"), "survey_date", "nps_score",
                      clean_str("comment").alias("comment"), "_cast_errors")
          # the source has no survey id: deterministic surrogate key from the record content
          .withColumn("survey_id", F.substring(F.sha2(F.concat_ws("|", "org_id", "survey_date", "nps_score",
                                                                   "comment"), 256), 1, 16))
          .join(F.broadcast(org_keys), "org_id", "left")
          # nps_score is an NPS index (-100..100), banded with the usual NPS reading
          .withColumn("nps_band", F.when(F.col("nps_score") >= 70, "excellent")
                      .when(F.col("nps_score") >= 30, "great").when(F.col("nps_score") >= 0, "good")
                      .when(F.col("nps_score").isNotNull(), "needs_improvement")))
    rules = [
        Rule("org_id_exists", F.col("_org_found").isNotNull()),
        Rule("survey_date_parseable", F.col("survey_date").isNotNull()),
        Rule("nps_score_present", F.col("nps_score").isNotNull(), description="survey without score"),
        Rule("nps_score_in_range", F.col("nps_score").isNull() | F.col("nps_score").between(lo, hi),
             description=f"nps_score in [{lo},{hi}]"),
    ]
    return run.publish("nps_surveys", df, rules, [s.zone("bronze", "nps_surveys"), s.zone("silver", "dim_orgs")],
                       drop_cols=("_cast_errors", "_org_found"))


def build_marketing(run: SilverRun, orgs: DataFrame) -> DataFrame:
    s = run.settings
    snap, _ = latest_snapshot(run.spark, s.zone("bronze", "marketing_touches"))
    run.ctx.add_input(s.zone("bronze", "marketing_touches"))
    org_keys = orgs.filter("is_current").select("org_id", F.lit(True).alias("_org_found"))
    df = (snap.select(clean_str("touch_id").alias("touch_id"), clean_str("org_id").alias("org_id"),
                      F.col("timestamp").alias("touch_ts"), F.to_date("timestamp").alias("touch_date"),
                      normalize_label("channel").alias("channel"), normalize_label("campaign").alias("campaign"),
                      "clicked", "converted", "_cast_errors")
          .join(F.broadcast(org_keys), "org_id", "left"))
    rules = [
        Rule("touch_id_not_null", F.col("touch_id").isNotNull()),
        Rule("org_id_exists", F.col("_org_found").isNotNull()),
        Rule("converted_parseable", has_cast_error("converted"), "flag", "converted is a boolean"),
    ]
    return run.publish("marketing_touches", df, rules, [s.zone("bronze", "marketing_touches"), s.zone("silver", "dim_orgs")],
                       drop_cols=("_cast_errors", "_org_found"))


def run(spark: SparkSession, settings: Settings) -> list[dict]:
    with RunContext(settings, "silver") as ctx:
        r = SilverRun(spark, settings, ctx)
        orgs = build_dim_orgs(r)
        build_dim_users(r, orgs)
        resources = build_dim_resources(r)
        build_usage_events(r, orgs, resources)
        build_support_tickets(r, orgs)
        build_billing(r, orgs)
        build_nps(r, orgs)
        build_marketing(r, orgs)
        r.write_dq()
        ctx.metric("dq_rules", len(r.dq))
    return r.dq
