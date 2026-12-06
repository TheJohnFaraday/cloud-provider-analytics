# Arquitectura final: Cloud Provider Analytics

**Diagrama v2.0 · 2026-12-07**: refleja la implementación ejecutable de este repositorio. La v1.0 está en la primera entrega ([`entregas/entrega1_diseno_y_fundacion.pdf`](entregas/entrega1_diseno_y_fundacion.pdf)); los cambios están en [`plan_de_correcciones.md`](plan_de_correcciones.md).

## 1. Problema, usuarios y criterios de éxito

El área de datos de un proveedor de nube ingesta, limpia, conforma y publica datos de clientes para tres consumidores:

| Usuario | Preguntas | Criterio de éxito medible (cómo se verifica) |
|---|---|---|
| FinOps | ¿Cuánto cuesta cada org por servicio y día? ¿Qué servicios concentran el gasto? ¿Cuánto facturamos en USD? ¿Hay gastos anómalos? | Q1, Q2 y Q4 responden desde Cassandra en < 50 ms (`evidence/queries/summary.json`); el 100 % del costo válido de Silver llega a Gold (conteos en `evidence/lake_inventory.md`); el detector de anomalías maximiza el recall con un presupuesto de ≤ 0,5 % de días marcados (~1 alerta por día para toda la plataforma) y, dentro de ese presupuesto, tiene más recall que el z-score y el percentil en la evaluación por inyección (`docs/analitica_ml.md`) |
| Soporte | ¿Cuántos tickets críticos hay por día? ¿Cuál es la tasa de SLA breach? ¿Cuál es el CSAT? | Q3 por día en los últimos 30 días, a nivel plataforma y por org |
| Producto / Usage | ¿Cuánto se usa GenAI (tokens) y a qué costo? ¿Qué huella de carbono hay? | Q5 con tokens y costo por 1 k tokens cuando existen (schema v2) |
| Plataforma de datos | ¿El pipeline es reproducible, idempotente y auditable? | `make pipeline` desde cero sin pasos manuales; re-ejecución con conteos idénticos (`evidence/idempotency.md`); 0 PII en Gold |

## 2. Diagrama de arquitectura (implementado)

```mermaid
flowchart LR
  subgraph SRC["Fuentes · data/source (zip oficial, SHA-256)"]
    CSV["7 CSV maestros<br/>customers, users, resources,<br/>support_tickets, marketing,<br/>nps_surveys, billing_monthly"]
    JSONL["usage_events_stream/*.jsonl<br/>120 fragmentos · 43 200 eventos<br/>schema v1→v2 (2025-07-18)"]
  end

  subgraph LAND["Landing · data/landing (inmutable)"]
    VERIFY{{"verify-landing<br/>SHA-256 por archivo"}}
  end

  subgraph BRONZE["Bronze · Parquet"]
    BB["bronze_batch<br/>schema explícito + typed cast<br/>ingest_ts, source_file, run_id<br/>part. ingest_date"]
    BS["bronze_stream (Structured Streaming)<br/>watermark 61 d · dropDuplicatesWithinWatermark(event_id)<br/>checkpoint · availableNow · part. event_date"]
    REC["reconcile (batch layer)<br/>Landing − Bronze stream<br/>→ usage_events_backfill"]
  end

  subgraph SILVER["Silver · Parquet"]
    DIM["dim_orgs (SCD2) · dim_users (email→SHA-256)<br/>dim_resources · support_tickets<br/>billing_monthly (USD) · nps · marketing"]
    FACT["usage_events<br/>dedupe global · v1/v2 · broadcast joins<br/>features · part. event_date"]
    Q[("quarantine/<tabla><br/>dq_failed_rules")]
  end

  subgraph GOLD["Gold · Parquet (marts)"]
    G1["FinOps: org_daily_usage_by_service ·<br/>revenue_by_org_month · revenue_by_month ·<br/>cost_anomaly_mart · top_services_by_org_14d"]
    G2["Soporte: tickets_by_org_date ·<br/>tickets_by_severity_date"]
    G3["Producto: genai_tokens_by_org_date"]
    ML["analytics: evaluación del detector<br/>anomaly_model_metrics"]
  end

  subgraph SERV["Serving · Cassandra 4.1 local / AstraDB · keyspace cloud_analytics"]
    T["10 tablas query-first<br/>upsert por PK (cassandra-driver)"]
    SPEED["org_service_usage_hourly<br/>(speed layer, foreachBatch)"]
  end

  CONS["Consumo: 5 consultas CQL (evidence/queries)<br/>cqlsh · BI (Grafana/Superset vía driver)"]

  CSV --> VERIFY
  JSONL --> VERIFY
  VERIFY --> BB
  VERIFY --> BS
  VERIFY --> REC
  BS -- ventana 1 h, update --> SPEED
  BB --> DIM
  BS --> FACT
  REC --> FACT
  DIM --> FACT
  DIM -.inválidos.-> Q
  FACT -.inválidos.-> Q
  FACT --> G1
  FACT --> G3
  DIM --> G1
  DIM --> G2
  G1 --> ML
  G1 --> T
  G2 --> T
  G3 --> T
  T --> CONS
  SPEED --> CONS

  subgraph TRANS["Capacidades transversales"]
    GOV["Calidad (reglas + quarantine) · Metadatos (manifiestos + catálogo)<br/>Linaje (lineage.jsonl) · Seguridad (PII seudonimizada, secretos por env)<br/>Observabilidad (logs JSON, progreso del stream) · Configuración externa"]
  end
```

El linaje real, generado a partir de las ejecuciones, está en [`evidence/lineage.md`](../evidence/lineage.md) y coincide con este diagrama.

## 3. Patrón: Lambda (ADR-001)

| Capa | Implementación | Latencia | Fuentes |
|---|---|---|---|
| Speed | `bronze_stream`: 3 queries sobre el mismo file source: Bronze, quarantine y vista horaria en Cassandra | Micro-batch (por trigger) | `usage_events_stream` |
| Batch | `bronze_batch`, `reconcile`, `silver`, `gold`, `analytics` | Diaria | Maestros, facturación y eventos (reconciliación) |
| Serving | Cassandra/AstraDB, upserts idempotentes | ms por consulta | Gold + speed layer |

Justificación: los maestros son diarios o mensuales y no necesitan streaming; los eventos sí. El batch layer **corrige** al speed layer: recupera los eventos tardíos y recalcula Silver y Gold completos, con baselines de anomalías sobre toda la historia.

## 4. Componentes y responsabilidades

| Componente | Código | Responsabilidad |
|---|---|---|
| Configuración | `config/pipeline.yaml`, `config/.env.example`, `config.py` | Parámetros externalizados; override `CPA__SECCION__CLAVE`; secretos solo por entorno |
| Landing | `jobs/landing.py` | Extracción del zip oficial y verificación de inmutabilidad |
| Perfilado | `jobs/profile.py` | Evidencia de exploración y medición del desorden temporal |
| Bronze batch | `jobs/bronze_batch.py` | CSV → Parquet tipado con columnas técnicas |
| Bronze streaming | `jobs/bronze_stream.py` | Structured Streaming con watermark, dedupe, checkpoint, quarantine y speed layer |
| Reconciliación | `jobs/bronze_reconcile.py` | Late data más allá del watermark |
| Silver | `jobs/silver.py`, `transforms/{cleaning,quality,scd}.py` | Normalización, reglas, quarantine, SCD2, joins, features |
| Gold | `jobs/gold.py`, `transforms/anomaly.py` | Marts y scoring de anomalías |
| Analítica | `jobs/analytics.py` | Evaluación del detector (inyección controlada) |
| Serving | `cql/schema.cql`, `serving/cassandra.py`, `jobs/serving_load.py`, `jobs/serving_queries.py` | Esquema query-first, carga por upsert, 5 consultas con evidencia |
| Metadatos | `metadata.py`, `jobs/report.py` | Manifiestos, linaje, catálogo, inventario, reporte DQ |
| Idempotencia | `jobs/idempotency.py` | Re-ejecución y comparación antes/después |
| Orquestación | `cli.py`, `Makefile`, `infra/docker-compose.yml` | Secuencia reproducible y limpieza/reinicio |

## 5. Matriz requisito → componente → evidencia

| Requisito (consigna) | Componente | Decisión | Evidencia |
|---|---|---|---|
| Ingesta batch con esquemas explícitos y columnas técnicas (§4.4) | `bronze_batch` | ADR-007 | `evidence/lake_inventory.md` |
| Streaming con esquema, watermark, dedupe, late data y checkpoint (§4.4) | `bronze_stream` + `reconcile` | ADR-008/009 | `evidence/streaming/`, `evidence/profiling/` |
| Calidad con quarantine (§4.4, §6.2) | `quality.py`, `silver` | ADR-010 | `evidence/data_quality/` |
| Silver: normalización, joins, nulos/outliers, v1/v2, SCD (§4.2) | `silver`, `scd.py` | ADR-012/013/014 | `docs/diccionario_de_datos.md`, `tests/` |
| ≥ 3 features (§6.2) | `silver` + `gold` | ADR-014 | 6 features en `org_daily_usage_by_service` |
| Anomalías con método justificado (§4.4) | `anomaly.py`, `analytics` | ADR-011 | `evidence/analytics/` |
| Marts de los 3 dominios con granos claros (§7.3) | `gold` | ADR-016 | `docs/diccionario_de_datos.md` |
| Keyspace y tablas query-first, carga desde Spark (§4.4) | `cql/schema.cql`, `serving_load` | ADR-015/016 | `evidence/serving/load_report.json` |
| 5 consultas con CQL, justificación y resultados (§7.4) | `serving_queries` | ADR-016/020 | `evidence/queries/`, `docs/serving_model.md` |
| Idempotencia (§4.4) | checkpoints, dynamic overwrite, upserts | ADR-006/008/015 | `evidence/idempotency.md` |
| Performance: particionado, control de archivos, tamaños (§4.4) | `io.py` | ADR-006 | `evidence/lake_inventory.md` |
| Gobierno (§4.4) | `metadata.py`, `report.py`, `docs/gobierno.md` | ADR-017/021/022 | `evidence/catalog.json`, `evidence/lineage.md` |
| Reproducibilidad (§8.2) | Docker, Makefile, zip versionado | ADR-002/003/004 | `README.md`, `evidence/landing_integrity.json` |

## 6. Relación 5V → decisiones

| V | En el dataset (medido) | Decisión de arquitectura |
|---|---|---|
| Volumen | 43 200 eventos en 60 días (~720 por día) más 7 maestros (~4 k filas); 13 MB crudos. El diseño apunta a escalar por particionado | Parquet + Snappy, partición por fecha, un archivo por partición; Spark escala horizontalmente cambiando `spark.master` |
| Velocidad | Eventos en 120 micro-lotes, desordenados (retraso máximo de 60 días); maestros diarios o mensuales | Lambda: streaming con watermark medido y checkpoint; batch diario; reconciliación |
| Variedad | CSV y JSONL; dos versiones de esquema; tags como lista JSON | Esquemas explícitos por fuente, superconjunto v1+v2, parseo de tags |
| Veracidad | `value` como texto (1 309) o nulo (877); `unit` faltante (2 038); costos < -0,01 (211); NPS e índices fuera de rango; subtotales con signo invertido (13); tasas USD ≠ 1 (160) | Typed cast con `_cast_errors`, reglas bloqueantes y flags, quarantine auditable, correcciones con flag |
| Valor | FinOps (costo, revenue, anomalías), Soporte (SLA, CSAT), Producto (GenAI, carbono) | 8 marts Gold, 10 tablas query-first, detector evaluado |

## 7. Flujo batch en términos de MapReduce (`org_daily_usage_by_service`)

- **Map**: cada evento válido de Silver emite `((org_id, usage_date, service), (1, cost_usd, requests, cpu_hours, storage_gb_hours, genai_tokens, carbon_kg))`.
- **Shuffle**: Spark particiona por la clave (hash) y lleva todos los valores de una clave a la misma tarea.
- **Reduce**: suma componente a componente. Las sumas son asociativas, así que Spark aplica *combiners* (agregación parcial) antes del shuffle.
- `top_services_by_org_14d` agrega un **map** que replica cada fila diaria en las 14 fechas `as_of` que la incluyen (`explode(sequence(...))`), un **reduce** por `(org, as_of, service)` y un **rank** por `(org, as_of)`.

## 8. Recursos y costos

- **Entorno validado**: Docker Desktop. El contenedor `pipeline` usa 2 GB para el driver Spark en `local[4]`; Cassandra usa 1 GB de heap. Requiere ~4 GB de RAM libre. Costo: USD 0.
- **Alternativa en la nube** (E1): Google Colab (free tier, ~12-13 GB de RAM según disponibilidad) y AstraDB serverless. Los precios y límites de los planes cambiaron desde E1: **verificar el precio vigente** antes de usarlos. La solución no depende de ningún servicio pago.
- **Esfuerzo**: la estimación de E1 (7 fases, ≤ 33 días-persona) se mantiene como referencia; el plan de correcciones y el backlog registran el trabajo real.

## 9. Supuestos y riesgos vigentes

| Supuesto o riesgo | Estado tras la implementación | Mitigación |
|---|---|---|
| Desorden < 1 h (E1) | **Refutado** por el perfilado | Watermark medido, configurable, y reconciliación batch |
| v2 coexiste con v1 | Confirmado: v2 desde el 2025-07-18, sin mezcla posterior | Esquema superconjunto; NULL = no medido |
| OOM en Colab | Bajo con este volumen; el entorno Docker usa 2 GB de driver | Particionado y `coalesce`; parámetros en config |
| Duplicados en Cassandra | Mitigado | Upsert por PK; verificado con conteos |
| Semántica de montos en ARS/EUR | Abierto | Se exponen moneda, tasa y subtotal local; validar con FinOps (backlog D2) |
| Particiones de Cassandra que crecen con los años | Abierto para el largo plazo | Bucket mensual (backlog D4) |
