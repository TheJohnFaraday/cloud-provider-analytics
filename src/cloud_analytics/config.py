"""Externalized configuration: config/pipeline.yaml + environment variables.

Precedence (highest first): CPA__SECTION__KEY env vars, the YAML file, nothing else.
Secrets (Cassandra/Astra credentials, PII salt) are only read from the environment.
"""
from __future__ import annotations

import copy
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = REPO_ROOT / "config" / "pipeline.yaml"
ENV_PREFIX = "CPA__"


def _coerce(raw: str, current: Any) -> Any:
    if isinstance(current, bool):
        return raw.strip().lower() in {"1", "true", "yes", "y"}
    if isinstance(current, int):
        return int(raw)
    if isinstance(current, float):
        return float(raw)
    if isinstance(current, list):
        return yaml.safe_load(raw)
    return raw


def apply_env_overrides(cfg: dict, environ: dict | None = None) -> dict:
    environ = os.environ if environ is None else environ
    out = copy.deepcopy(cfg)
    for key, value in environ.items():
        if not key.startswith(ENV_PREFIX):
            continue
        parts = [p.lower() for p in key[len(ENV_PREFIX):].split("__") if p]
        node = out
        for part in parts[:-1]:
            node = node.setdefault(part, {})
        node[parts[-1]] = _coerce(value, node.get(parts[-1]))
    return out


def _load_dotenv(path: Path) -> None:
    """Minimal .env loader (no extra dependency). Existing env vars win."""
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip())


@dataclass
class Settings:
    raw: dict
    root: Path = field(default=REPO_ROOT)

    def section(self, name: str) -> dict:
        return self.raw.get(name, {})

    def path(self, name: str) -> Path:
        p = Path(self.raw["paths"][name])
        return p if p.is_absolute() else self.root / p

    # Data lake zones
    def zone(self, zone: str, table: str = "") -> str:
        base = self.path("lake") / zone
        return str(base / table) if table else str(base)

    def checkpoint(self, name: str) -> str:
        return str(self.path("checkpoints") / name)

    # Secrets / serving connection (env only)
    @property
    def serving_backend(self) -> str:
        return os.environ.get("SERVING_BACKEND", "cassandra").lower()

    @property
    def keyspace(self) -> str:
        return self.raw["serving"]["keyspace"]

    @property
    def pii_salt(self) -> str:
        return os.environ.get("PII_HASH_SALT", "local-dev-salt")


def load_settings(config_path: str | Path | None = None) -> Settings:
    _load_dotenv(REPO_ROOT / "config" / ".env")
    path = Path(config_path or os.environ.get("CPA_CONFIG", DEFAULT_CONFIG))
    with open(path) as fh:
        cfg = yaml.safe_load(fh)
    return Settings(raw=apply_env_overrides(cfg))
