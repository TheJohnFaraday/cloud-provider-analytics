from datetime import date, datetime

from pyspark.sql import functions as F

from cloud_analytics.transforms.cleaning import (normalize_month, normalize_region, normalize_service,
                                                 normalize_severity, safe_bool, safe_date, safe_double,
                                                 safe_timestamp, typed_cast)


def _col(spark, values, fn):
    df = spark.createDataFrame([(v,) for v in values], "raw string")
    return [r[0] for r in df.select(fn(F.col("raw"))).collect()]


def test_safe_double_fallbacks(spark):
    assert _col(spark, ["12.5", " 3 ", "1,234.50", "N/A", "", None, "abc", "-0.005", "1e3"], safe_double) == \
        [12.5, 3.0, 1234.5, None, None, None, None, -0.005, 1000.0]


def test_safe_bool_variants(spark):
    assert _col(spark, ["true", "True", "1", "yes", "false", "0", "no", "maybe", None], safe_bool) == \
        [True, True, True, True, False, False, False, None, None]


def test_safe_timestamp_formats(spark):
    out = _col(spark, ["2026-09-01T12:00:00Z", "2026-09-01 12:00:00", "2026-09-01T09:00:00-03:00", "garbage"],
               safe_timestamp)
    assert out[:3] == [datetime(2026, 9, 1, 12, 0, 0)] * 3
    assert out[3] is None


def test_safe_date_formats(spark):
    assert _col(spark, ["2025-03-05", "2025/03/05", "x"], safe_date) == [date(2025, 3, 5), date(2025, 3, 5), None]


def test_normalize_service_aliases(spark):
    assert _col(spark, ["Compute", " compute", "ec2", "GenAI", "gen-ai", "DB", "net", "unknown"],
                normalize_service) == ["compute", "compute", "compute", "genai", "genai", "database",
                                       "networking", None]


def test_normalize_region_variants(spark):
    assert _col(spark, ["us-east", "US_EAST", " useast ", "us-east-1", "AP-NORTHEAST", "eu_central", "mars-1"],
                normalize_region) == ["us-east", "us-east", "us-east", "us-east", "ap-northeast", "eu-central", None]


def test_normalize_severity_and_month(spark):
    assert _col(spark, ["CRITICAL", "sev1", "med", "Low"], normalize_severity) == ["critical", "critical",
                                                                                 "medium", "low"]
    assert _col(spark, ["2026-09", "2026-09-01", "09/2026", "sept"], normalize_month) == \
        ["2026-09", "2026-09", "2026-09", None]


def test_typed_cast_records_cast_errors(spark):
    df = spark.createDataFrame([("1", "10.5", "file.csv"), ("2", "N/A", "file.csv"), ("3", "oops", "file.csv")],
                               "id string, value string, source_file string")
    out = typed_cast(df, {"value": "double"}, passthrough=["source_file"]).orderBy("id").collect()
    assert [r.value for r in out] == [10.5, None, None]
    # "N/A" is a null token (missing), "oops" is a failed cast
    assert [r._cast_errors for r in out] == [[], [], ["value"]]
