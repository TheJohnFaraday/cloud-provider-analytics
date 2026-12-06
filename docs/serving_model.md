# Modelo de serving (Cassandra / AstraDB)

Versión 2.0 · 2026-12-07 · Decisiones: ADR-003 (backend), ADR-015 (carga), ADR-016 (query-first), ADR-020 (ventanas)

## 1. Principios de diseño

Cassandra responde rápido solo cuando la consulta fija una partición completa y recorre un rango contiguo de su clustering key. Por eso el modelo es **query-first**:

1. Se parte de cada consulta de negocio y se diseña **una tabla por consulta**, desnormalizada. Las tablas se cargan desde marts Gold que ya tienen ese grano: Cassandra no agrega ni hace joins.
2. **Partition key** = el filtro de igualdad de la consulta (org, severidad, scope o mes). Así cada consulta toca una sola partición.
3. **Clustering key** = el orden o rango de la consulta (fecha `DESC` para "los últimos N días", `rank` para el top-N). Así los rangos y `LIMIT` se resuelven leyendo en forma secuencial.
4. Ninguna consulta usa `ALLOW FILTERING`, índices secundarios ni vistas materializadas.
5. La carga es un **upsert** por clave primaria: re-cargar el mismo Gold no duplica. `serving_load` compara las filas enviadas con las filas en Cassandra y falla si no coinciden (`evidence/serving/load_report.json`).
6. Las ventanas ("últimos 14 / 30 días", "mes actual") se calculan respecto de la **última fecha con datos** (2025-08-31) y no de la fecha del sistema, porque el dataset es histórico (ADR-020).

El DDL completo está en [`cql/schema.cql`](../cql/schema.cql). Las consultas, con los parámetros de la última corrida, están en [`cql/queries.cql`](../cql/queries.cql) (las genera el paso `queries`).

## 2. Consultas obligatorias

Los parámetros de la demo se derivan de Gold (`evidence/queries/summary.json`): la org de mayor costo con uso GenAI (`org_53lc58dr`), la fecha de corte 2025-08-31 y, para Q3b, la org con más tickets críticos en la ventana (`org_w3zp08j3`). Se pueden fijar en `config/pipeline.yaml` → `queries`.

### Q1 · Costos y requests diarios por organización y servicio en un rango de fechas

```sql
SELECT usage_date, service, daily_cost_usd, requests, cpu_hours, storage_gb_hours, events
FROM cloud_analytics.org_daily_usage_by_service
WHERE org_id = 'org_53lc58dr' AND usage_date >= '2025-08-25' AND usage_date <= '2025-08-31';
```

- **Tabla**: `PRIMARY KEY ((org_id), usage_date, service)`, con `usage_date DESC`.
- **Por qué**: el usuario de FinOps siempre consulta una org. El rango de fechas es un slice contiguo de la clustering key, y el servicio queda como segunda columna de clustering para tener una fila por (día, servicio).
- **Partición**: ~60 días × 6 servicios = < 400 filas por org. Para historias de años se agregaría un bucket mensual a la partition key (backlog D4).

### Q2 · Top-N servicios por costo acumulado en los últimos 14 días

```sql
SELECT rank, service, cost_window_usd, days_with_usage
FROM cloud_analytics.top_services_by_org_14d
WHERE org_id = 'org_53lc58dr' AND as_of_date = '2025-08-31' LIMIT 5;
```

- **Tabla**: `PRIMARY KEY ((org_id, as_of_date), rank)`, con `rank ASC`.
- **Por qué**: Cassandra no puede agregar 14 días y ordenar por un valor calculado. Gold precalcula la ventana móvil para **cada** fecha de corte y numera el ranking. El top-N queda en una partición chica, ya ordenada, y `LIMIT N` sirve para cualquier N ≤ 6.
- **Consistencia verificada**: el paso `queries` recalcula el top-5 sumando los últimos 14 días de la tabla de Q1 y lo compara con Q2 (diferencia máxima 0,0 USD, `summary.json` → `consistency_checks`).

### Q3 · Tickets críticos y tasa de SLA breach por día, últimos 30 días

```sql
SELECT date, tickets, open_tickets, sla_breached, sla_breach_rate, avg_csat
FROM cloud_analytics.tickets_by_severity_date
WHERE severity = 'critical' AND date >= '2025-08-02' AND date <= '2025-08-31';
```

- **Tabla**: `PRIMARY KEY ((severity), date)`, con `date DESC`. Son 4 particiones con ≤ 1 fila por día cada una.
- **Variante por organización (Q3b)**: `tickets_by_org_date`, con `PRIMARY KEY ((org_id), severity, date)`. La severidad va **antes** que la fecha en el clustering, así la consulta fija la severidad y recorre un rango de fechas sin `ALLOW FILTERING`.

```sql
SELECT date, tickets, sla_breached, sla_breach_rate, avg_csat
FROM cloud_analytics.tickets_by_org_date
WHERE org_id = 'org_w3zp08j3' AND severity = 'critical' AND date >= '2025-08-02' AND date <= '2025-08-31';
```

### Q4 · Revenue mensual con créditos e impuestos, normalizado a USD

```sql
SELECT month, currency, fx_rate_to_usd, subtotal_usd, credits_usd, taxes_usd, revenue_usd, usage_cost_usd
FROM cloud_analytics.revenue_by_org_month WHERE org_id = 'org_53lc58dr';

SELECT month, subtotal_usd, credits_usd, taxes_usd, revenue_usd, orgs, invoices
FROM cloud_analytics.revenue_by_month WHERE scope = 'all';
```

- **Tablas**: `revenue_by_org_month` con `PRIMARY KEY ((org_id), month)`; `revenue_by_month` con `PRIMARY KEY ((scope), month)`, donde `scope = 'all'`.
- **Por qué**: hay dos consumidores, el gestor de cuenta (por org) y finanzas (toda la plataforma). La partición constante `scope` permite leer el total de la plataforma de una sola partición, sin un full scan. Con 12 meses por año, el tamaño no es un problema.
- La conversión a USD (tasa de la factura; USD = 1) y el cálculo `revenue = subtotal − créditos + impuestos` se hacen en Silver y Gold (ADR-018). Cassandra solo sirve el resultado, junto con `currency` y `fx_rate_to_usd` para auditar.

### Q5 · Tokens GenAI y costo estimado por día

```sql
SELECT date, genai_tokens, genai_requests, genai_cost_usd, cost_per_1k_tokens_usd, tokens_measured
FROM cloud_analytics.genai_tokens_by_org_date
WHERE org_id = 'org_53lc58dr' AND date >= '2025-08-18' AND date <= '2025-08-31';
```

- **Tabla**: `PRIMARY KEY ((org_id), date)`, con `date DESC`.
- **Por qué**: igual que Q1, pero solo con el servicio `genai` y las métricas v2. `tokens_measured` distingue "0 tokens" de "no medido" (eventos v1, ADR-014). Solo hay filas para los días con uso GenAI ("cuando existan").

### Extras

| Id | Pregunta | Tabla | Clave |
|---|---|---|---|
| X1 | Anomalías de costo del mes | `cost_anomalies_by_month` | `((usage_month), usage_date, org_id, service)` |
| X2 | Uso horario near real-time (speed layer) | `org_service_usage_hourly` | `((org_id, usage_date), window_start, service)` |

`cost_anomaly_mart` tiene `PRIMARY KEY ((org_id), usage_date, service)` y guarda el score de cada día. Sirve para ver la serie de una org con su costo esperado.

## 3. Resultados (corrida limpia)

| Id | Filas | Latencia (ms) | Evidencia |
|---|---:|---:|---|
| Q1 | 34 | 1,1 | [`Q1_daily_cost_requests_by_org_service.txt`](../evidence/queries/Q1_daily_cost_requests_by_org_service.txt) |
| Q2 | 5 | 0,5 | [`Q2_top_services_by_cost_14d.txt`](../evidence/queries/Q2_top_services_by_cost_14d.txt) |
| Q3 | 15 | 0,7 | [`Q3_critical_tickets_sla_breach_30d.txt`](../evidence/queries/Q3_critical_tickets_sla_breach_30d.txt) |
| Q3b | 2 | 0,7 | [`Q3b_critical_tickets_sla_breach_30d_by_org.txt`](../evidence/queries/Q3b_critical_tickets_sla_breach_30d_by_org.txt) |
| Q4 | 3 | 0,6 | [`Q4_monthly_revenue_usd_by_org.txt`](../evidence/queries/Q4_monthly_revenue_usd_by_org.txt) |
| Q4b | 3 | 0,4 | [`Q4b_monthly_revenue_usd_platform.txt`](../evidence/queries/Q4b_monthly_revenue_usd_platform.txt) |
| Q5 | 11 | 0,6 | [`Q5_genai_tokens_cost_by_day.txt`](../evidence/queries/Q5_genai_tokens_cost_by_day.txt) |
| X1 | 27 | 0,6 | [`X1_cost_anomalies_current_month.txt`](../evidence/queries/X1_cost_anomalies_current_month.txt) |
| X2 | 12 | 0,5 | [`X2_speed_layer_hourly_usage.txt`](../evidence/queries/X2_speed_layer_hourly_usage.txt) |

Latencia medida por el driver de Python contra Cassandra 4.1 local (un nodo, misma máquina). Es la latencia del cliente sin red, no un benchmark. Las mismas consultas, ejecutadas en `cqlsh`, están en [`evidence/queries/cqlsh_output.txt`](../evidence/queries/cqlsh_output.txt).

Ejemplo (Q2):

| rank | service | cost_window_usd | days_with_usage |
|---:|---|---:|---:|
| 1 | genai | 256,42 | 11 |
| 2 | analytics | 249,39 | 13 |
| 3 | compute | 228,50 | 12 |
| 4 | database | 170,79 | 14 |
| 5 | storage | 31,35 | 11 |

Revenue de la plataforma (Q4b): 2025-06 67.447,97 USD · 2025-07 55.657,80 USD · 2025-08 60.888,84 USD, con 80 facturas por mes.

## 4. Carga e idempotencia

| Tabla | Filas Gold → Cassandra |
|---|---:|
| `org_daily_usage_by_service` | 11.050 |
| `top_services_by_org_14d` | 15.599 |
| `tickets_by_severity_date` | 364 |
| `tickets_by_org_date` | 984 |
| `revenue_by_org_month` | 240 |
| `revenue_by_month` | 3 |
| `genai_tokens_by_org_date` | 1.131 |
| `cost_anomaly_mart` | 11.050 |
| `cost_anomalies_by_month` | 43 |
| `org_service_usage_hourly` (speed layer) | 39.908 |

- Carga con prepared statements (`INSERT` = upsert) y `execute_concurrent_with_args` dentro de `mapPartitions`, con concurrencia 64 (ADR-015).
- La re-ejecución deja los mismos conteos (`evidence/idempotency.md`).
- El speed layer escribe ventanas horarias en modo `update`. Cada micro-batch sobrescribe la ventana con su valor más reciente, así que repetir un batch no suma dos veces.

## 5. AstraDB

- Con `SERVING_BACKEND=astra`, `connection_params()` usa el Secure Connect Bundle y el token (variables de entorno, nunca en el repo), y `create_schema` omite el `CREATE KEYSPACE`: en Astra el keyspace se crea desde la consola.
- Las tablas y consultas son idénticas.
- `notebooks/colab_astradb_quickstart.ipynb` permite hacerlo sin Docker.
- **Limitación**: la evidencia de esta entrega es contra Cassandra local. La validación con una base Astra real está en el backlog (D1).
