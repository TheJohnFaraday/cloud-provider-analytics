"""Landing: extraction and integrity of the official dataset (ADR-002).

The course dataset is versioned as data/source/cloud_provider_challenge_dataset_v1.zip.
`extract` unpacks datalake/landing/* into data/landing/ only when Landing is empty;
`verify` recomputes the SHA-256 of every Landing file and compares it with
data/source/landing_manifest.json, so the pipeline refuses to run on modified raw data.
"""
from __future__ import annotations

import hashlib
import json
import zipfile
from pathlib import Path, PurePosixPath

from ..config import Settings
from ..logging_utils import get_logger, log_event

log = get_logger("landing")
ZIP_PREFIX = "datalake/landing/"


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def manifest_of(landing: Path) -> dict[str, str]:
    return {str(p.relative_to(landing)): _sha256(p) for p in sorted(landing.rglob("*")) if p.is_file()}


def _manifest_path(settings: Settings) -> Path:
    return settings.path("source_zip").parent / "landing_manifest.json"


def extract(settings: Settings) -> dict:
    landing = settings.path("landing")
    zip_path = settings.path("source_zip")
    if landing.exists() and any(landing.iterdir()):
        log_event(log, "landing already present, not overwritten (immutable)", path=str(landing))
        return verify(settings)
    landing.mkdir(parents=True, exist_ok=True)
    extracted = 0
    with zipfile.ZipFile(zip_path) as zf:
        for info in zf.infolist():
            name = PurePosixPath(info.filename)
            if info.is_dir() or not info.filename.startswith(ZIP_PREFIX):
                continue
            rel = PurePosixPath(*name.parts[2:])
            if ".." in rel.parts or rel.is_absolute():  # zip-slip guard
                raise ValueError(f"unsafe path in archive: {info.filename}")
            target = landing / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(zf.read(info))
            extracted += 1
    manifest_file = _manifest_path(settings)
    if not manifest_file.exists():
        manifest_file.write_text(json.dumps({"source": zip_path.name, "source_sha256": _sha256(zip_path),
                                             "files": manifest_of(landing)}, indent=1))
    log_event(log, "landing extracted", files=extracted, source=zip_path.name)
    return verify(settings)


def verify(settings: Settings) -> dict:
    landing = settings.path("landing")
    expected = json.loads(_manifest_path(settings).read_text())["files"]
    actual = manifest_of(landing)
    missing = sorted(set(expected) - set(actual))
    unexpected = sorted(set(actual) - set(expected))
    modified = sorted(k for k in set(expected) & set(actual) if expected[k] != actual[k])
    result = {"files": len(actual), "missing": missing, "unexpected": unexpected, "modified": modified,
              "ok": not (missing or unexpected or modified)}
    out = settings.path("evidence")
    out.mkdir(parents=True, exist_ok=True)
    (out / "landing_integrity.json").write_text(json.dumps(result, indent=2))
    log_event(log, "landing integrity verified", **{k: (v if isinstance(v, (bool, int)) else len(v))
                                                   for k, v in result.items()})
    if not result["ok"]:
        raise RuntimeError(f"Landing does not match data/source/landing_manifest.json: {result}")
    return result
