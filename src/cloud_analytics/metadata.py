"""Operational metadata: one JSON manifest per job run plus a lineage log.

Every job wraps its work in `RunContext`; it records inputs, outputs (rows, files,
bytes, partitions), metrics and status. `data/_meta/lineage.jsonl` keeps one edge
per (input -> output) so the lineage graph is rebuilt from facts, not drawn by hand.
"""
from __future__ import annotations

import json
import os
import time
import traceback
import uuid
from datetime import datetime, timezone
from pathlib import Path

from .config import Settings
from .logging_utils import get_logger, log_event

log = get_logger("metadata")


def path_stats(path: str | Path) -> dict:
    """Files, bytes and partition directories of a Parquet dataset (ignores metadata files)."""
    p = Path(path)
    if not p.exists():
        return {"files": 0, "bytes": 0, "partitions": 0}
    files = [f for f in p.rglob("*.parquet") if "_spark_metadata" not in f.parts]
    partitions = {f.parent for f in files if f.parent != p}
    return {
        "files": len(files),
        "bytes": sum(f.stat().st_size for f in files),
        "partitions": len(partitions),
    }


class RunContext:
    def __init__(self, settings: Settings, job: str, run_id: str | None = None):
        self.settings = settings
        self.job = job
        self.run_id = run_id or os.environ.get("CPA_RUN_ID") or uuid.uuid4().hex[:12]
        self.started = datetime.now(timezone.utc)
        self.inputs: list[str] = []
        self.outputs: list[dict] = []
        self.metrics: dict = {}
        self.status = "running"
        self._t0 = time.monotonic()

    def add_input(self, path: str) -> None:
        if path not in self.inputs:
            self.inputs.append(str(path))

    def add_output(self, name: str, path: str, rows: int | None = None, sources: list[str] | None = None,
                   **extra) -> None:
        """`sources`: the inputs this output is derived from (default: every input of the job)."""
        for src in sources or []:
            self.add_input(src)
        entry = {"name": name, "path": str(path), "rows": rows, **path_stats(path), **extra,
                 "sources": [str(x) for x in (sources or self.inputs)]}
        self.outputs.append(entry)
        log_event(log, "output written", job=self.job, run_id=self.run_id, **entry)

    def metric(self, key: str, value) -> None:
        self.metrics[key] = value

    def __enter__(self) -> "RunContext":
        log_event(log, "job started", job=self.job, run_id=self.run_id)
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.status = "failed" if exc else "succeeded"
        manifest = {
            "run_id": self.run_id,
            "job": self.job,
            "status": self.status,
            "started_at": self.started.isoformat(timespec="seconds"),
            "duration_s": round(time.monotonic() - self._t0, 2),
            "inputs": self.inputs,
            "outputs": self.outputs,
            "metrics": self.metrics,
        }
        if exc:
            manifest["error"] = "".join(traceback.format_exception_only(exc_type, exc)).strip()
        self._persist(manifest)
        log_event(log, "job finished", job=self.job, run_id=self.run_id,
                  status=self.status, duration_s=manifest["duration_s"])
        return False  # never swallow exceptions

    def _persist(self, manifest: dict) -> None:
        meta = self.settings.path("meta")
        runs = meta / "runs"
        runs.mkdir(parents=True, exist_ok=True)
        stamp = self.started.strftime("%Y%m%dT%H%M%S")
        (runs / f"{stamp}_{self.job}_{self.run_id}.json").write_text(json.dumps(manifest, indent=2, default=str))
        if self.status != "succeeded":
            return
        root = str(self.settings.root) + "/"
        with open(meta / "lineage.jsonl", "a") as fh:
            for out in self.outputs:
                for src in out["sources"]:
                    fh.write(json.dumps({
                        "run_id": self.run_id, "job": self.job, "at": manifest["started_at"],
                        "source": src.replace(root, ""), "target": out["path"].replace(root, ""),
                    }) + "\n")
