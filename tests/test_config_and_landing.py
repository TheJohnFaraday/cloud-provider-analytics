import json

import pytest

from cloud_analytics.config import Settings, apply_env_overrides, load_settings
from cloud_analytics.jobs.landing import extract, verify
from cloud_analytics.serving.cassandra import schema_statements


def test_env_overrides_are_typed():
    cfg = {"streaming": {"watermark": "1 hour", "max_files_per_trigger": 4, "speed_layer_enabled": True}}
    out = apply_env_overrides(cfg, {"CPA__STREAMING__WATERMARK": "2 hours",
                                    "CPA__STREAMING__MAX_FILES_PER_TRIGGER": "8",
                                    "CPA__STREAMING__SPEED_LAYER_ENABLED": "false", "OTHER": "x"})
    assert out["streaming"] == {"watermark": "2 hours", "max_files_per_trigger": 8, "speed_layer_enabled": False}
    assert cfg["streaming"]["watermark"] == "1 hour"  # original untouched


def test_landing_integrity_detects_modified_file(tmp_path):
    import zipfile
    zpath = tmp_path / "src" / "ds.zip"
    zpath.parent.mkdir()
    with zipfile.ZipFile(zpath, "w") as zf:
        zf.writestr("datalake/landing/users.csv", "user_id\nu1\n")
        zf.writestr("datalake/landing/usage_events_stream/events_part_0000.jsonl", "{}\n")
        zf.writestr("README.txt", "not landing")
    s = load_settings()
    raw = json.loads(json.dumps(s.raw))
    raw["paths"].update({"source_zip": str(zpath), "landing": str(tmp_path / "landing"),
                         "evidence": str(tmp_path / "evidence")})
    settings = Settings(raw=raw)
    assert extract(settings)["ok"]
    assert sorted(p.name for p in (tmp_path / "landing").rglob("*") if p.is_file()) == \
        ["events_part_0000.jsonl", "users.csv"]
    (tmp_path / "landing" / "users.csv").write_text("user_id\nTAMPERED\n")
    with pytest.raises(RuntimeError, match="modified"):
        verify(settings)


def test_astra_schema_skips_keyspace_creation():
    local = schema_statements("cloud_analytics", "cassandra")
    astra = schema_statements("my_ks", "astra")
    assert local[0].upper().startswith("CREATE KEYSPACE")
    assert not any(s.upper().startswith("CREATE KEYSPACE") for s in astra)
    assert all("my_ks." in s for s in astra)
