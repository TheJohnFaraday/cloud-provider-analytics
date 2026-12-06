"""Cassandra / AstraDB access with the Python driver (ADR-015).

Writes are prepared INSERTs (Cassandra INSERT == upsert by primary key), executed
concurrently from each Spark partition, so re-loading the same Gold data never
creates duplicates.
"""
from __future__ import annotations

import os
import re
import time
from pathlib import Path

from ..config import REPO_ROOT, Settings
from ..logging_utils import get_logger, log_event

log = get_logger("cassandra")
SCHEMA_FILE = REPO_ROOT / "cql" / "schema.cql"


def connection_params() -> dict:
    """Everything needed to connect, read from the environment (never from files in git)."""
    backend = os.environ.get("SERVING_BACKEND", "cassandra").lower()
    if backend == "astra":
        bundle, token = os.environ.get("ASTRA_SECURE_BUNDLE_PATH"), os.environ.get("ASTRA_TOKEN")
        if not bundle or not token:
            raise RuntimeError("SERVING_BACKEND=astra requires ASTRA_SECURE_BUNDLE_PATH and ASTRA_TOKEN")
        return {"backend": "astra", "bundle": bundle, "token": token}
    return {
        "backend": "cassandra",
        "hosts": os.environ.get("CASSANDRA_HOSTS", "127.0.0.1").split(","),
        "port": int(os.environ.get("CASSANDRA_PORT", "9042")),
        "username": os.environ.get("CASSANDRA_USERNAME") or None,
        "password": os.environ.get("CASSANDRA_PASSWORD") or None,
    }


def connect(params: dict | None = None, retries: int = 10, wait_s: float = 6.0):
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster
    from cassandra.policies import DCAwareRoundRobinPolicy

    params = params or connection_params()
    last = None
    for attempt in range(1, retries + 1):
        try:
            if params["backend"] == "astra":
                cluster = Cluster(cloud={"secure_connect_bundle": params["bundle"]},
                                  auth_provider=PlainTextAuthProvider("token", params["token"]),
                                  protocol_version=4)
            else:
                auth = (PlainTextAuthProvider(params["username"], params["password"])
                        if params.get("username") else None)
                cluster = Cluster(params["hosts"], port=params["port"], auth_provider=auth,
                                  load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="datacenter1"),
                                  protocol_version=5)
            return cluster, cluster.connect()
        except Exception as exc:  # NoHostAvailable while the node is still starting
            last = exc
            log_event(log, "cassandra not reachable, retrying", attempt=attempt, error=str(exc)[:200])
            time.sleep(wait_s)
    raise RuntimeError(f"Cannot connect to {params['backend']}: {last}")


def schema_statements(keyspace: str, backend: str, path: Path = SCHEMA_FILE) -> list[str]:
    text = re.sub(r"--[^\n]*", "", path.read_text())
    stmts = [s.strip() for s in text.split(";") if s.strip()]
    stmts = [s.replace("cloud_analytics.", f"{keyspace}.") for s in stmts]
    if backend == "astra":
        # Astra keyspaces are created from the console/DevOps API, not through CQL
        stmts = [s for s in stmts if not s.upper().startswith("CREATE KEYSPACE")]
    else:
        stmts = [s.replace("KEYSPACE IF NOT EXISTS cloud_analytics", f"KEYSPACE IF NOT EXISTS {keyspace}")
                 for s in stmts]
    return stmts


def create_schema(settings: Settings) -> int:
    params = connection_params()
    cluster, session = connect(params)
    try:
        stmts = schema_statements(settings.keyspace, params["backend"])
        for stmt in stmts:
            session.execute(stmt, timeout=60)
        log_event(log, "schema applied", statements=len(stmts), keyspace=settings.keyspace)
        return len(stmts)
    finally:
        cluster.shutdown()


def _write_partition(rows, params: dict, cql: str, columns: list[str], concurrency: int):
    from cassandra.concurrent import execute_concurrent_with_args

    cluster, session = connect(params, retries=3)
    try:
        prepared = session.prepare(cql)
        buf, written = [], 0
        for row in rows:
            buf.append(tuple(row[c] for c in columns))
            if len(buf) >= 1000:
                execute_concurrent_with_args(session, prepared, buf, concurrency=concurrency,
                                             raise_on_first_error=True)
                written += len(buf)
                buf = []
        if buf:
            execute_concurrent_with_args(session, prepared, buf, concurrency=concurrency, raise_on_first_error=True)
            written += len(buf)
        yield written
    finally:
        cluster.shutdown()


def upsert_dataframe(df, keyspace: str, table: str, columns: list[str], concurrency: int = 64,
                     partitions: int = 4) -> int:
    """Upsert every row of `df` into keyspace.table; returns rows sent."""
    params = connection_params()
    cql = (f"INSERT INTO {keyspace}.{table} ({', '.join(columns)}) "
           f"VALUES ({', '.join('?' for _ in columns)})")
    rdd = df.select(*columns).coalesce(partitions).rdd
    return int(rdd.mapPartitions(lambda it: _write_partition(it, params, cql, columns, concurrency)).sum() or 0)


def count_rows(session, keyspace: str, table: str) -> int:
    return session.execute(f"SELECT COUNT(*) FROM {keyspace}.{table}", timeout=120).one()[0]
