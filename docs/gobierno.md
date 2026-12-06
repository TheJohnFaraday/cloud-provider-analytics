# Gobierno de datos: calidad, metadatos, linaje, responsabilidades, seguridad y observabilidad

Versión 1.0 · 2026-12-07 · Aplica a la solución implementada (no a componentes aspiracionales).

Cada capacidad transversal de la consigna (§4.4, §7.2 punto 7) se resume en una tabla: qué se implementó, dónde está y cómo verificarlo.

## 1. Calidad

| Control | Implementación | Evidencia verificable |
|---|---|---|
| Tipado explícito con fallback controlado | `transforms/cleaning.py::typed_cast` + `_cast_errors` (ADR-007) | `evidence/profiling/landing_profile.md` |
| Reglas declarativas bloqueantes y flags | `transforms/quality.py` (`Rule`, `apply_rules`) y las reglas de cada tabla en `jobs/silver.py` | `evidence/data_quality/dq_report.md` |
| Quarantine en Parquet | `data/lake/quarantine/<tabla>/` con `dq_failed_rules` y `dq_checked_at` | `evidence/data_quality/quarantine_samples/*.csv` |
| Integridad de Landing (inmutable) | SHA-256 por archivo contra `data/source/landing_manifest.json`; el pipeline aborta si no coincide | `evidence/landing_integrity.json` |
| Unicidad de claves naturales | Dedupe en Bronze (exacto) y en Silver (por clave); chequeo post-ejecución | `evidence/idempotency.md` (sección de unicidad) |
| Consistencia Gold ↔ Serving | `serving_load` falla si las filas de Cassandra ≠ Gold; Q2 se contrasta con la agregación de Q1 | `evidence/serving/load_report.json`, `evidence/queries/summary.json` |
| Pruebas | 28 tests unitarios de transformaciones, calidad, SCD2, anomalías, marts, configuración e integridad | `evidence/tests/pytest_output.txt`, `junit.xml` |

## 2. Metadatos

- **Manifiesto por ejecución** (`data/_meta/runs/<ts>_<job>_<run_id>.json`): job, `run_id`, estado, duración, inputs, outputs con filas/archivos/bytes/particiones, métricas (reglas DQ, progreso del stream, conteos de carga) y error si falló.
- **Catálogo** (`data/_meta/catalog.json`, copiado a `evidence/catalog.json`): por dataset, zona, ruta, filas, archivos, tamaño, columnas de partición, owner y el esquema con la **clasificación** de cada columna (`PII`, `pseudonymized`, `internal`). Se regenera con `cli report` a partir de lo que realmente existe en el lake.
- **Columnas técnicas** en Bronze: `ingest_ts`, `source_file` (nombre del archivo de Landing), `ingest_date` o `event_date`, `run_id`. En Silver se agregan `dq_<regla>` y `is_late_recovered`; en dimensiones, `valid_from`, `valid_to`, `is_current` y `row_hash`.
- **Diccionario de datos**: [`docs/diccionario_de_datos.md`](diccionario_de_datos.md).

## 3. Linaje

- Cada `RunContext` exitoso registra aristas `origen → destino` en `data/_meta/lineage.jsonl`, con las fuentes **reales** de cada output (no el producto cartesiano de inputs y outputs del job).
- `cli report` las consolida en un grafo Mermaid y una tabla: [`evidence/lineage.md`](../evidence/lineage.md).
- A nivel registro: `source_file` y `run_id` en Bronze; `recovered_by` / `is_late_recovered` para los eventos recuperados por reconciliación.

## 4. Responsabilidades (RACI)

R = responsable de ejecutar, A = aprueba y rinde cuentas, C = consultado, I = informado.

| Activo / proceso | Data Engineering | FinOps | Soporte | Producto |
|---|---|---|---|---|
| Landing + integridad (`extract`, `verify-landing`) | **A/R** | I | I | I |
| Bronze batch (maestros) | **A/R** | I | I | I |
| Bronze streaming + speed layer + checkpoints | **A/R** | I | I | I |
| Reglas DQ y quarantine (Silver) | **R** | **A** (uso/costo, billing) | **A** (tickets) | **A** (NPS, marketing) |
| `org_daily_usage_by_service`, `revenue_*`, `cost_anomaly_mart`, `top_services_*` | R | **A** | I | C |
| `tickets_by_*` | R | I | **A** | I |
| `genai_tokens_by_org_date` | R | C | I | **A** |
| Keyspace Cassandra/AstraDB, accesos y tokens | **A/R** | I | I | I |
| Umbrales (anomalías, SLA, watermark) | R (watermark: **A/R**) | **A** (anomalías) | **A** (SLA) | I |

Data Engineering es un único integrante, Juan Ignacio Fernández Dinardo, responsable de todos los componentes técnicos (ADR-022). Los owners de negocio de los marts están en `catalog.json` (columna `owner`).

## 5. Seguridad y acceso

| Aspecto | Decisión |
|---|---|
| Secretos | Solo por variables de entorno o `config/.env` (en `.gitignore`); el repo trae `config/.env.example` vacío. En Colab, `getpass` (ADR-017) |
| PII | `users.email` se seudonimiza en Silver (`email_sha256`, SHA-256 con salt de `PII_HASH_SALT`) y solo se conserva el dominio. Ninguna tabla Gold ni de Cassandra contiene PII. Los recursos marcados `pii:true` en sus tags se exponen como `is_pii_tagged` para auditoría |
| Acceso por zona (propuesta operativa) | Landing/Bronze: solo el rol de ingesta (contienen el email en claro). Silver: ingeniería de datos. Gold: analistas de cada dominio |
| Serving | AstraDB: un token *Database Administrator* para la carga y uno *Read Only User* para BI. Cassandra local (demo): sin autenticación, expuesta solo en `127.0.0.1:9042`. Para un entorno compartido se habilita `PasswordAuthenticator`; el código ya acepta `CASSANDRA_USERNAME/PASSWORD` |
| Repositorio | Sin credenciales ni datos sensibles: el dataset es sintético (de la cátedra), con emails `@example.com` |
| Integridad | Landing es de solo lectura para el pipeline y se verifica por hash en cada corrida |

## 6. Observabilidad

| Señal | Dónde | Uso |
|---|---|---|
| Logs estructurados (JSON lines) | stdout y `logs/pipeline.log` (copia en `evidence/logs_pipeline.jsonl`) | Inicio/fin de cada job con `run_id` y duración; outputs con filas, archivos y bytes; reglas DQ; reintentos de conexión |
| Progreso del streaming | `evidence/streaming/progress_<query>.json` y `summary_<query>.json` (una re-ejecución sin datos nuevos escribe `*_noop.json`) | Filas por micro-batch, `numRowsDroppedByWatermark`, watermark y filas de estado |
| Métricas por ejecución | `data/_meta/runs/*.json` | Comparación entre corridas (volúmenes, duración, fallas DQ) |
| Calidad | `evidence/data_quality/dq_report.md` | Tasa de falla por regla; una suba anómala indica un problema en la fuente |
| Manejo de errores | El CLI captura la excepción, la registra con stack trace, marca el manifiesto como `failed` y sale con código 1; el `RunContext` nunca oculta excepciones | `make` corta la cadena ante cualquier falla |
| Reintentos | La conexión a Cassandra/Astra reintenta con espera fija (10 × 6 s) mientras el nodo arranca | Logs `cassandra not reachable, retrying` |

Límites conocidos: no hay alertas activas ni dashboard de observabilidad. La integración con un stack de métricas (por ejemplo, exportar los manifiestos a OTEL o Prometheus) queda en el backlog como deseable.
