"""Small, testable column-level cleaning functions (casts with controlled fallback, normalization)."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

NULL_TOKENS = ["", "null", "none", "nan", "n/a", "na", "-"]
_NUMERIC_RE = r"^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$"
_TRUE = ["true", "1", "yes", "y", "t"]
_FALSE = ["false", "0", "no", "n", "f"]

SERVICE_ALIASES = {
    "compute": "compute", "ec2": "compute", "vm": "compute",
    "storage": "storage", "s3": "storage",
    "database": "database", "db": "database",
    "networking": "networking", "network": "networking", "net": "networking",
    "analytics": "analytics",
    "genai": "genai", "gen-ai": "genai", "gen_ai": "genai",
}
CANONICAL_SERVICES = sorted(set(SERVICE_ALIASES.values()))
CANONICAL_REGIONS = ["us-east", "us-west", "eu-west", "eu-central", "sa-east", "ap-south", "ap-northeast"]
PLAN_ALIASES = {"free": "free", "standard": "standard", "std": "standard", "pro": "pro",
                "professional": "pro", "enterprise": "enterprise", "ent": "enterprise"}
SEVERITY_ALIASES = {"low": "low", "medium": "medium", "med": "medium", "high": "high",
                    "critical": "critical", "crit": "critical", "sev1": "critical"}


def clean_str(col: Column | str) -> Column:
    """Trim and turn null-like tokens into real NULLs."""
    c = F.trim(F.col(col) if isinstance(col, str) else col)
    return F.when(c.isNull() | F.lower(c).isin(NULL_TOKENS), F.lit(None)).otherwise(c)


def safe_double(col: Column | str) -> Column:
    c = F.regexp_replace(clean_str(col), r"[,\s$]", "")
    return F.when(c.rlike(_NUMERIC_RE), c.cast("double"))


def safe_long(col: Column | str) -> Column:
    return F.round(safe_double(col)).cast("long")


def safe_int(col: Column | str) -> Column:
    return F.round(safe_double(col)).cast("int")


def safe_bool(col: Column | str) -> Column:
    c = F.lower(clean_str(col))
    return F.when(c.isin(_TRUE), F.lit(True)).when(c.isin(_FALSE), F.lit(False))


def safe_timestamp(col: Column | str) -> Column:
    c = clean_str(col)
    return F.coalesce(
        F.to_timestamp(c),
        F.to_timestamp(c, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(c, "yyyy/MM/dd HH:mm:ss"),
        F.to_timestamp(c, "yyyy-MM-dd"),
    )


def safe_date(col: Column | str) -> Column:
    c = clean_str(col)
    return F.coalesce(F.to_date(c, "yyyy-MM-dd"), F.to_date(c, "yyyy/MM/dd"), F.to_date(F.to_timestamp(c)))


CASTERS = {
    "double": safe_double, "int": safe_int, "long": safe_long, "bool": safe_bool,
    "timestamp": safe_timestamp, "date": safe_date, "string": clean_str,
}


def typed_cast(df: DataFrame, types: dict[str, str], passthrough: list[str] | None = None) -> DataFrame:
    """Apply explicit types (string columns are only cleaned). `_cast_errors` lists the
    columns whose non-null raw value could not be cast: controlled fallback to NULL
    that stays visible to the quality rules instead of being lost."""
    passthrough = passthrough or []
    exprs, errors = [], []
    for name in df.columns:
        if name in passthrough:
            exprs.append(F.col(name))
            continue
        kind = types.get(name, "string")
        typed = CASTERS[kind](F.col(name))
        exprs.append(typed.alias(name))
        if kind != "string":
            errors.append(F.when(clean_str(name).isNotNull() & typed.isNull(), F.lit(name)))
    err = F.array_compact(F.array(*errors)) if errors else F.array().cast("array<string>")
    return df.select(*exprs, err.alias("_cast_errors"))


def _map_lookup(mapping: dict[str, str], key: Column) -> Column:
    m = F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])
    return m[key]


def normalize_service(col: Column | str) -> Column:
    key = F.lower(clean_str(col))
    return _map_lookup(SERVICE_ALIASES, key)


def normalize_region(col: Column | str) -> Column:
    """'US_EAST', 'useast', ' us-east-1 ' -> 'us-east'. Unknown -> NULL.
    The dataset uses provider-agnostic regions without the zone number, so a
    trailing number (AWS style) is dropped."""
    key = F.regexp_replace(F.regexp_replace(F.lower(clean_str(col)), r"[^a-z0-9]", ""), r"\d+$", "")
    mapping = {r.replace("-", ""): r for r in CANONICAL_REGIONS}
    return _map_lookup(mapping, key)


def normalize_plan(col: Column | str) -> Column:
    return _map_lookup(PLAN_ALIASES, F.lower(clean_str(col)))


def normalize_severity(col: Column | str) -> Column:
    return _map_lookup(SEVERITY_ALIASES, F.lower(clean_str(col)))


def normalize_label(col: Column | str) -> Column:
    """Free-text categorical -> lower snake case ('Fintech ' -> 'fintech')."""
    return F.regexp_replace(F.lower(clean_str(col)), r"\s+", "_")


def normalize_month(col: Column | str) -> Column:
    """'2026-09', '2026-09-01', '09/2026' -> '2026-09'."""
    c = clean_str(col)
    return F.coalesce(
        F.when(c.rlike(r"^\d{4}-\d{2}$"), c),
        F.when(c.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.substring(c, 1, 7)),
        F.when(c.rlike(r"^\d{2}/\d{4}$"), F.concat(F.substring(c, 4, 4), F.lit("-"), F.substring(c, 1, 2))),
    )
