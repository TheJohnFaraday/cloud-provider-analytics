# Diccionario de datos

Versión 2.0 · 2026-12-07

El esquema técnico exacto de cada tabla (tipos, nulabilidad y clasificación de cada columna) se regenera en cada corrida en [`evidence/catalog.json`](../evidence/catalog.json). Las filas y los tamaños están en [`evidence/lake_inventory.md`](../evidence/lake_inventory.md). Este documento agrega el significado de negocio, el origen y las reglas de cada campo.

**Clasificación** (ADR-021): `internal` para la mayoría de los campos; `pii` para el email en Bronze; `pseudonymized` para el hash del email en Silver; `confidential` para facturación. La clasificación de cada columna está en el catálogo.

**Convenciones**: nombres en `snake_case`; montos en USD con sufijo `_usd`; fechas `date` en UTC; timestamps `timestamp` en UTC. Las columnas `dq_<regla>` son flags de calidad (`true` = cumple). Un `NULL` en una métrica significa "no medido", nunca 0 (ADR-014).

## 1. Landing (inmutable, `data/landing/`)

| Fuente | Formato | Filas | Clave | Contenido |
|---|---|---:|---|---|
| `customers_orgs.csv` | CSV | 80 | `org_id` | Organizaciones cliente: industria, región, plan, enterprise, alta, vendedor, lifecycle, fuente de marketing y NPS |
| `users.csv` | CSV | 800 | `user_id` | Usuarios por organización: email (PII), rol, activo, alta, último login |
| `resources.csv` | CSV | 400 | `resource_id` | Recursos cloud: servicio, región, alta, estado, tags (lista JSON) |
| `support_tickets.csv` | CSV | 1.000 | `ticket_id` | Tickets: categoría, severidad, alta, resolución, CSAT, `sla_breached` |
| `marketing_touches.csv` | CSV | 1.500 | `touch_id` | Contactos de marketing: campaña, canal, timestamp, click, conversión |
| `nps_surveys.csv` | CSV | 92 | (sin clave) | Encuestas NPS: fecha, índice NPS (−100 a 100), comentario |
| `billing_monthly.csv` | CSV | 240 | `invoice_id` | Facturas mensuales: subtotal, créditos, impuestos, moneda, tasa a USD |
| `usage_events_stream/*.jsonl` | JSONL (120 archivos) | 43.200 | `event_id` | Eventos de uso; esquema v1 y v2 (ver §2.2) |

Integridad: SHA-256 de cada archivo en `data/source/landing_manifest.json`, verificado en cada corrida (ADR-002).

## 2. Bronze (`data/lake/bronze/`)

Bronze conserva el dato fuente **tipado** (cast seguro: si un valor no se puede convertir queda `NULL` y se registra en `_cast_errors`), sin normalizar valores.

### 2.1 Columnas técnicas comunes

| Columna | Tipo | Descripción |
|---|---|---|
| `source_file` | string | Archivo de Landing de origen (`_metadata.file_name`) |
| `ingest_ts` | timestamp | Momento de ingesta |
| `ingest_date` | date | Partición de los maestros: fecha del snapshot (ADR-013) |
| `run_id` | string | Corrida que escribió el registro (cruza con `data/_meta/runs/`) |
| `_cast_errors` | array<string> | Columnas que no se pudieron castear al tipo esperado |

### 2.2 `bronze/usage_events` (streaming, partición `event_date`)

| Columna | Tipo | Descripción |
|---|---|---|
| `event_id` | string | Clave natural; dedupe con watermark de 61 días (ADR-008) |
| `event_ts_raw` / `event_ts` | string / timestamp | Timestamp de origen y su versión tipada (event time) |
| `event_date` | date | Fecha del evento; partición |
| `org_id`, `resource_id` | string | Organización y recurso |
| `service`, `region` | string | Tal como vienen (con alias y variantes) |
| `metric`, `value`, `unit` | string, double, string | Métrica medida (`requests`, `cpu_hours`, `storage_gb_hours`, …), valor y unidad |
| `cost_usd_increment` | double | Costo incremental del evento en USD |
| `schema_version` | int | 1 o 2. La v2 (desde 2025-07-18) agrega `carbon_kg` y `genai_tokens` |
| `carbon_kg` | double | Solo v2: huella de carbono estimada |
| `genai_tokens` | bigint | Solo v2: tokens consumidos por servicios GenAI |

`bronze/usage_events_backfill` tiene el mismo esquema más `recovered_by`. Contiene los eventos que la reconciliación encontró en Landing y que el stream no escribió (llegaron después del watermark).

## 3. Silver (`data/lake/silver/`)

Silver tiene los datos conformados: valores normalizados, reglas de calidad aplicadas, joins con dimensiones y features. Los registros que no cumplen una regla de tipo `quarantine` van a `data/lake/quarantine/<tabla>` con `dq_failed_rules` y `dq_checked_at` (reglas en [`evidence/data_quality/dq_report.md`](../evidence/data_quality/dq_report.md)).

### 3.1 `silver/usage_events` (40.956 filas, partición `event_date`)

| Columna | Tipo | Origen / regla |
|---|---|---|
| `event_id` | string | Único en toda la tabla (dedupe global de stream + backfill) |
| `event_ts`, `event_date`, `event_hour` | timestamp, date, int | Event time; `event_hour` = hora UTC (feature) |
| `org_id`, `org_name`, `plan_tier`, `industry` | string | `org_id` debe existir en `dim_orgs` vigente; el resto viene del join broadcast |
| `resource_id` | string | Recurso del evento |
| `service` | string | Normalizado a `compute`, `storage`, `database`, `networking`, `analytics` o `genai` (alias como `ec2`, `s3`, `db`, `gen-ai`). Si falta, se toma del recurso |
| `region` | string | Normalizada a `us-east`, `us-west`, `eu-west`, `eu-central`, `sa-east`, `ap-south` o `ap-northeast`. Si falta, se toma del recurso |
| `metric`, `value`, `unit` | string, double, string | `metric` en minúsculas; si hay `value`, se exige `unit` |
| `cost_usd` | double | `cost_usd_increment`. Debe ser ≥ −0,01; entre −0,01 y 0 se marca con `dq_small_negative_cost` |
| `requests` | double | **Feature**: `value` cuando `metric = requests` |
| `cpu_hours` | double | **Feature**: `value` cuando `metric = cpu_hours` |
| `storage_gb_hours` | double | **Feature**: `value` cuando `metric = storage_gb_hours` |
| `genai_tokens` | bigint | **Feature** v2; `NULL` en v1 (no medido) |
| `carbon_kg` | double | **Feature** v2; `NULL` en v1 |
| `schema_version` | int | Si falta, se infiere (2 si trae campos v2) |
| `is_late_recovered` | boolean | `true` si el evento vino de la reconciliación (late data) |
| `source_file`, `ingest_ts` | string, timestamp | Trazabilidad hasta Landing |
| `dq_region_known`, `dq_value_present`, `dq_small_negative_cost` | boolean | Flags de calidad |

### 3.2 Dimensiones y maestros

| Tabla | Filas | Clave | Campos derivados y reglas |
|---|---:|---|---|
| `dim_orgs` | 80 | `org_id` + `valid_from` | **SCD2** (ADR-013): `row_hash`, `valid_from`, `valid_to` (9999-12-31 si está abierta) e `is_current`. `plan_tier` normalizado (`std` → `standard`). `nps_score` fuera de [−100, 100] → `NULL` con flag |
| `dim_users` | 800 | `user_id` | `email_sha256` = SHA-256(email normalizado + sal secreta) y `email_domain`. **El email en claro no pasa a Silver** (ADR-017) |
| `dim_resources` | 400 | `resource_id` | `tags` parseado de la lista JSON; `tag_env`, `tag_costcenter` e `is_pii_tagged` (tag `pii:true`) |
| `support_tickets` | 1.000 | `ticket_id` | `status` (open/closed), `created_date`, `sla_target_hours` (según la política de `config`), `resolution_days`. `sla_breached` viene de la fuente; si faltara, se recalcula y `sla_source` = `recomputed` (ADR-019). CSAT fuera de [1, 5] → `NULL` con flag |
| `billing_monthly` | 240 | `invoice_id` | `billing_month` (YYYY-MM). `fx_rate_to_usd`: 1,0 para USD, con flag si la fuente decía otra cosa; la tasa de la factura para ARS/EUR. `subtotal_sign_corrected` si el subtotal venía negativo con impuestos positivos. `taxes_imputed` cuando faltan impuestos. Montos `*_usd` y `total_usd` = subtotal − créditos + impuestos (ADR-018) |
| `nps_surveys` | 73 | `survey_id` | Clave sustituta = 16 primeros caracteres de SHA-256(org, fecha, score, comentario). `nps_band`: excellent ≥ 70, great ≥ 30, good ≥ 0, needs_improvement < 0. Las encuestas sin score (19) van a quarantine |
| `marketing_touches` | 1.500 | `touch_id` | `touch_ts`, `touch_date`, `clicked` y `converted` como booleanos |

## 4. Gold (`data/lake/gold/`)

| Mart | Grano | Filas | Partición | Dominio | Pregunta |
|---|---|---:|---|---|---|
| `org_daily_usage_by_service` | org, día, servicio | 11.050 | `usage_month` | FinOps | Q1 |
| `top_services_by_org_14d` | org, fecha de corte, rank | 15.599 | `as_of_month` | FinOps | Q2 |
| `tickets_by_severity_date` | severidad, día | 364 | — | Soporte | Q3 |
| `tickets_by_org_date` | org, severidad, día | 984 | — | Soporte | Q3 (variante por org) |
| `revenue_by_org_month` | org, mes | 240 | — | FinOps | Q4 |
| `revenue_by_month` | mes | 3 | — | FinOps | Q4 (plataforma) |
| `genai_tokens_by_org_date` | org, día | 1.131 | — | Producto/GenAI | Q5 |
| `cost_anomaly_mart` | org, día, servicio | 11.050 | `usage_month` | FinOps | Anomalías (ADR-011) |
| `anomaly_model_metrics` | método | 3 | — | FinOps | Evaluación del detector |

### 4.1 Métricas

| Mart | Columna | Definición |
|---|---|---|
| `org_daily_usage_by_service` | `events` | Eventos válidos del día |
| | `daily_cost_usd` | Σ `cost_usd` |
| | `requests`, `cpu_hours`, `storage_gb_hours` | Σ de cada feature; `NULL` si no hubo mediciones |
| | `genai_tokens`, `carbon_kg` | Σ de los eventos v2; `NULL` si no se midió |
| | `late_recovered_events` | Eventos que entraron por la reconciliación |
| | `schema_v2_share` | Proporción de eventos v2 |
| `top_services_by_org_14d` | `cost_window_usd` | Σ `daily_cost_usd` en los 14 días que terminan en `as_of_date`, inclusive |
| | `days_with_usage` | Días con costo dentro de la ventana |
| | `rank` | 1 = servicio de mayor costo; desempate por nombre |
| `tickets_by_*` | `tickets`, `open_tickets` | Tickets creados en el día y cuántos siguen abiertos |
| | `sla_breached`, `sla_breach_rate` | Tickets con SLA incumplido y su proporción sobre `tickets` |
| | `avg_csat`, `csat_responses` | CSAT promedio de los válidos (1-5) y cuántos respondieron |
| | `avg_resolution_days` | Promedio de `resolution_days` de los cerrados |
| `revenue_by_org_month` | `subtotal_local` | Subtotal en la moneda de la factura |
| | `subtotal_usd`, `credits_usd`, `taxes_usd` | Montos × `fx_rate_to_usd` |
| | `revenue_usd` | `subtotal_usd − credits_usd + taxes_usd` |
| | `usage_cost_usd` | Costo de uso del mes según los eventos, para contrastar con lo facturado |
| | `fx_source`, `taxes_imputed` | Origen de la tasa e indicador de impuestos imputados |
| `genai_tokens_by_org_date` | `genai_tokens`, `genai_requests`, `genai_cost_usd` | Σ del servicio `genai` |
| | `cost_per_1k_tokens_usd` | Costo GenAI / tokens × 1.000, solo para eventos con tokens medidos |
| | `tokens_measured` | `true` si hubo al menos un evento v2 con tokens |
| `cost_anomaly_mart` | `expected_cost_usd` | Mediana de las 14 observaciones previas |
| | `log_ratio` | ln((costo + ε) / (esperado + ε)) |
| | `robust_z`, `zscore` | Puntajes MAD y z-score del log-ratio dentro de la serie |
| | `flag_mad`, `flag_zscore`, `flag_percentile` | Flag de cada método |
| | `is_anomaly`, `anomaly_score`, `anomaly_method` | Resultado del método elegido (MAD, umbral 3,0) |
| | `cost_delta_usd` | Costo − esperado |

## 5. Serving (Cassandra / AstraDB, keyspace `cloud_analytics`)

Cada tabla está diseñada para una consulta (query-first). El DDL está en [`cql/schema.cql`](../cql/schema.cql) y la justificación en [`docs/serving_model.md`](serving_model.md).

| Tabla | Partition key | Clustering | Fuente |
|---|---|---|---|
| `org_daily_usage_by_service` | `org_id` | `usage_date DESC, service` | Gold |
| `top_services_by_org_14d` | `(org_id, as_of_date)` | `rank` | Gold |
| `tickets_by_severity_date` | `severity` | `date DESC` | Gold |
| `tickets_by_org_date` | `org_id` | `severity, date DESC` | Gold |
| `revenue_by_org_month` | `org_id` | `month DESC` | Gold |
| `revenue_by_month` | `scope` (`'all'`) | `month DESC` | Gold |
| `genai_tokens_by_org_date` | `org_id` | `date DESC` | Gold |
| `cost_anomaly_mart` | `org_id` | `usage_date DESC, service` | Gold |
| `cost_anomalies_by_month` | `usage_month` | `usage_date DESC, org_id, service` | Gold, solo `is_anomaly` |
| `org_service_usage_hourly` | `(org_id, usage_date)` | `window_start DESC, service` | Speed layer (streaming) |

Las columnas son las de Gold con el mismo nombre y tipo (`double`, `bigint`, `date`, `text`, `boolean`). No se publica PII en serving.
