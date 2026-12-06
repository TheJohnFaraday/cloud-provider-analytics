"""Evidence generation from what actually exists in the lake and in the run metadata:
inventory (paths, rows, files, sizes), metadata catalog, quality report with
quarantine samples, and the lineage graph rebuilt from run manifests.
"""
from __future__ import annotations

import csv
import json
import re
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..config import Settings
from ..logging_utils import get_logger, log_event
from ..metadata import RunContext, path_stats

log = get_logger("report")
ZONES = ["bronze", "silver", "gold", "quarantine"]
PII_COLUMNS = {"email"}
PSEUDONYMIZED = {"email_sha256"}
OWNERS = {
    "bronze": "Data Engineering (ingesta)",
    "silver": "Data Engineering (conformado)",
    "quarantine": "Data Engineering (calidad)",
    "gold": {"tickets": "Soporte", "genai": "Producto/Usage", "default": "FinOps"},
}


def _owner(zone: str, table: str) -> str:
    owner = OWNERS[zone]
    if isinstance(owner, dict):
        return next((v for k, v in owner.items() if k in table), owner["default"])
    return owner


def _human(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def inventory(spark: SparkSession, settings: Settings) -> list[dict]:
    items = []
    root = settings.path("lake")
    for zone in ZONES:
        zdir = root / zone
        if not zdir.exists():
            continue
        for tdir in sorted(p for p in zdir.iterdir() if p.is_dir() and not p.name.endswith("__staging")):
            stats = path_stats(tdir)
            if not stats["files"]:
                continue
            df = spark.read.parquet(str(tdir))
            part_cols = sorted({m.group(1) for f in tdir.rglob("*.parquet")
                                for m in re.finditer(r"/(\w+)=", str(f.relative_to(root)))})
            items.append({
                "zone": zone, "table": tdir.name, "path": str(tdir.relative_to(settings.root)),
                "rows": df.count(), **stats, "partition_by": part_cols, "owner": _owner(zone, tdir.name),
                "schema": [{"name": f.name, "type": f.dataType.simpleString(), "nullable": f.nullable,
                            "classification": "PII" if f.name in PII_COLUMNS else
                            ("pseudonymized" if f.name in PSEUDONYMIZED else "internal")}
                           for f in df.schema.fields],
            })
    return items


def write_inventory(items: list[dict], evidence: Path) -> None:
    lines = ["# Inventario del Data Lake", "",
             "Generado por `python -m cloud_analytics.cli report` a partir de los archivos Parquet existentes.", "",
             "| Zona | Tabla | Filas | Archivos | Tamaño | Particiones | Particionado por | Owner |",
             "|---|---|---:|---:|---:|---:|---|---|"]
    for it in items:
        lines.append(f"| {it['zone']} | `{it['table']}` | {it['rows']:,} | {it['files']} | {_human(it['bytes'])} | "
                     f"{it['partitions']} | {', '.join(it['partition_by']) or '-'} | {it['owner']} |")
    total = sum(i["bytes"] for i in items)
    lines += ["", f"Total: {len(items)} datasets, {sum(i['files'] for i in items)} archivos, {_human(total)}.", ""]
    (evidence / "lake_inventory.md").write_text("\n".join(lines))


def write_catalog(items: list[dict], settings: Settings) -> None:
    catalog = [{k: v for k, v in it.items()} for it in items]
    for target in (settings.path("meta") / "catalog.json", settings.path("evidence") / "catalog.json"):
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(catalog, indent=2))


def write_dq(spark: SparkSession, settings: Settings) -> dict:
    ev = settings.path("evidence") / "data_quality"
    samples_dir = ev / "quarantine_samples"
    samples_dir.mkdir(parents=True, exist_ok=True)
    rules_file = settings.path("meta") / "dq" / "silver_rules.json"
    rules = json.loads(rules_file.read_text()) if rules_file.exists() else []
    lines = ["# Reporte de calidad (Silver)", "",
             "Una fila por regla. `quarantine` bloquea el registro; `flag` lo conserva marcado (`dq_<regla>`).", "",
             "| Tabla | Regla | Acción | Fallas | Revisados | Tasa | Descripción |",
             "|---|---|---|---:|---:|---:|---|"]
    for r in rules:
        lines.append(f"| {r['table']} | `{r['rule']}` | {r['action']} | {r['failed']:,} | {r['checked']:,} | "
                     f"{r['fail_rate']:.3%} | {r['description']} |")
    qroot = settings.path("lake") / "quarantine"
    sampled = {}
    lines += ["", "## Muestras de quarantine", ""]
    for tdir in sorted(p for p in qroot.iterdir() if p.is_dir()) if qroot.exists() else []:
        if not path_stats(tdir)["files"]:
            continue
        df = spark.read.parquet(str(tdir))
        cols = [c for c in df.columns if c not in ("dq_checked_at",)]
        rule_names = [r["rule"] for r in df.select(F.explode("dq_failed_rules").alias("rule")).distinct().collect()]
        out_rows = []
        for rule in sorted(rule_names):
            out_rows += df.filter(F.array_contains("dq_failed_rules", rule)).orderBy(*cols[:1]).limit(5).collect()
        with open(samples_dir / f"{tdir.name}.csv", "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(cols)
            for row in out_rows:
                w.writerow(["|".join(map(str, v)) if isinstance(v, list) else v for v in (row[c] for c in cols)])
        sampled[tdir.name] = {"rows_in_quarantine": df.count(), "rules": sorted(rule_names),
                              "sample_rows": len(out_rows)}
        lines.append(f"- `{tdir.name}`: {sampled[tdir.name]['rows_in_quarantine']:,} registros; reglas: "
                     f"{', '.join(sorted(rule_names))}; muestra en "
                     f"[`quarantine_samples/{tdir.name}.csv`](quarantine_samples/{tdir.name}.csv)")
    (ev / "dq_report.md").write_text("\n".join(lines) + "\n")
    (ev / "dq_rules.json").write_text(json.dumps(rules, indent=2))
    return sampled


def write_lineage(settings: Settings) -> int:
    lfile = settings.path("meta") / "lineage.jsonl"
    if not lfile.exists():
        return 0
    edges = {}
    for line in lfile.read_text().splitlines():
        e = json.loads(line)
        edges[(e["source"], e["target"])] = e["job"]

    def node(p: str) -> str:
        return re.sub(r"[^A-Za-z0-9_]", "_", p)

    def label(p: str) -> str:
        p = p.replace("data/lake/", "").replace("data/", "")
        return p

    lines = ["# Linaje (generado desde data/_meta/lineage.jsonl)", "",
             "Cada arista es un hecho registrado por un job exitoso (`RunContext`), no un dibujo manual.", "",
             "```mermaid", "flowchart LR"]
    nodes = {n for pair in edges for n in pair}
    for n in sorted(nodes):
        lines.append(f'  {node(n)}["{label(n)}"]')
    for (src, dst), job in sorted(edges.items()):
        lines.append(f"  {node(src)} -->|{job}| {node(dst)}")
    lines += ["```", "", "| Origen | Destino | Job |", "|---|---|---|"]
    lines += [f"| `{s}` | `{d}` | {j} |" for (s, d), j in sorted(edges.items())]
    (settings.path("evidence") / "lineage.md").write_text("\n".join(lines) + "\n")
    return len(edges)


def run(spark: SparkSession, settings: Settings) -> dict:
    with RunContext(settings, "report") as ctx:
        evidence = settings.path("evidence")
        evidence.mkdir(parents=True, exist_ok=True)
        items = inventory(spark, settings)
        write_inventory(items, evidence)
        write_catalog(items, settings)
        sampled = write_dq(spark, settings)
        n_edges = write_lineage(settings)
        result = {"datasets": len(items), "quarantine_tables": len(sampled), "lineage_edges": n_edges}
        for k, v in result.items():
            ctx.metric(k, v)
        log_event(log, "evidence generated", **result)
    return result
