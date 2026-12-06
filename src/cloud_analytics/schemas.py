"""Explicit schemas for every Landing source.

Landing is read with all-string schemas so that malformed values never make Spark
drop or null a whole record silently; Bronze then applies the typed cast in
`TYPE_SPECS` through `cleaning.typed_cast`, which records failed casts per row.
"""
from pyspark.sql.types import StringType, StructField, StructType


def _strings(*cols: str) -> StructType:
    return StructType([StructField(c, StringType(), True) for c in cols])


BATCH_SOURCES = {
    "customers_orgs": {
        "file": "customers_orgs.csv",
        "schema": _strings("org_id", "org_name", "industry", "hq_region", "plan_tier", "is_enterprise",
                           "signup_date", "sales_rep", "lifecycle_stage", "marketing_source", "nps_score"),
        "types": {"is_enterprise": "bool", "signup_date": "date", "nps_score": "int"},
        "categorical": ["industry", "hq_region", "plan_tier", "lifecycle_stage", "marketing_source"],
    },
    "users": {
        "file": "users.csv",
        "schema": _strings("user_id", "org_id", "email", "role", "active", "created_at", "last_login"),
        "types": {"active": "bool", "created_at": "timestamp", "last_login": "timestamp"},
        "categorical": ["role", "active"],
    },
    "resources": {
        "file": "resources.csv",
        "schema": _strings("resource_id", "org_id", "service", "region", "created_at", "state", "tags_json"),
        "types": {"created_at": "timestamp"},
        "categorical": ["service", "region", "state"],
    },
    "support_tickets": {
        "file": "support_tickets.csv",
        "schema": _strings("ticket_id", "org_id", "category", "severity", "created_at", "resolved_at", "csat",
                           "sla_breached"),
        "types": {"created_at": "timestamp", "resolved_at": "timestamp", "csat": "int", "sla_breached": "bool"},
        "categorical": ["category", "severity", "csat", "sla_breached"],
    },
    "marketing_touches": {
        "file": "marketing_touches.csv",
        "schema": _strings("touch_id", "org_id", "campaign", "channel", "timestamp", "clicked", "converted"),
        "types": {"timestamp": "timestamp", "clicked": "bool", "converted": "bool"},
        "categorical": ["campaign", "channel"],
    },
    "nps_surveys": {
        "file": "nps_surveys.csv",
        "schema": _strings("org_id", "survey_date", "nps_score", "comment"),
        "types": {"survey_date": "date", "nps_score": "int"},
        "categorical": ["comment"],
    },
    "billing_monthly": {
        "file": "billing_monthly.csv",
        "schema": _strings("invoice_id", "org_id", "month", "subtotal", "credits", "taxes", "currency",
                           "exchange_rate_to_usd"),
        "types": {"subtotal": "double", "credits": "double", "taxes": "double", "exchange_rate_to_usd": "double"},
        "categorical": ["month", "currency"],
    },
}

# Superset of v1 and v2: v1 files simply have no carbon_kg / genai_tokens keys.
USAGE_EVENT_SCHEMA = _strings(
    "event_id", "timestamp", "org_id", "resource_id", "service", "region", "metric", "value", "unit",
    "cost_usd_increment", "schema_version", "carbon_kg", "genai_tokens",
)

USAGE_EVENT_TYPES = {
    "value": "double",
    "cost_usd_increment": "double",
    "schema_version": "int",
    "carbon_kg": "double",
    "genai_tokens": "long",
}
