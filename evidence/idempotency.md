# Evidencia de idempotencia

Ejecutado: 2026-12-06T15:37:14+00:00. Re-ejecución completa del pipeline (sin regenerar Landing) sobre el estado existente: Bronze batch (mismo `ingest_date`), streaming con checkpoint, reconciliación, Silver, Gold, analítica y carga a Cassandra.

**Veredicto: IDEMPOTENTE**

- Filas de entrada procesadas por el stream en la re-ejecución: 0 (el checkpoint ya registra todos los archivos)
- Claves duplicadas después: 0

## Data Lake (filas)

| Dataset | Antes | Después | Igual |
|---|---:|---:|:-:|
| `bronze/billing_monthly` | 240 | 240 | ✅ |
| `bronze/customers_orgs` | 80 | 80 | ✅ |
| `bronze/marketing_touches` | 1,500 | 1,500 | ✅ |
| `bronze/nps_surveys` | 92 | 92 | ✅ |
| `bronze/resources` | 400 | 400 | ✅ |
| `bronze/support_tickets` | 1,000 | 1,000 | ✅ |
| `bronze/usage_events` | 43,200 | 43,200 | ✅ |
| `bronze/users` | 800 | 800 | ✅ |
| `gold/anomaly_model_metrics` | 3 | 3 | ✅ |
| `gold/cost_anomaly_mart` | 11,050 | 11,050 | ✅ |
| `gold/genai_tokens_by_org_date` | 1,131 | 1,131 | ✅ |
| `gold/org_daily_usage_by_service` | 11,050 | 11,050 | ✅ |
| `gold/revenue_by_month` | 3 | 3 | ✅ |
| `gold/revenue_by_org_month` | 240 | 240 | ✅ |
| `gold/tickets_by_org_date` | 984 | 984 | ✅ |
| `gold/tickets_by_severity_date` | 364 | 364 | ✅ |
| `gold/top_services_by_org_14d` | 15,599 | 15,599 | ✅ |
| `silver/billing_monthly` | 240 | 240 | ✅ |
| `silver/dim_orgs` | 80 | 80 | ✅ |
| `silver/dim_resources` | 400 | 400 | ✅ |
| `silver/dim_users` | 800 | 800 | ✅ |
| `silver/marketing_touches` | 1,500 | 1,500 | ✅ |
| `silver/nps_surveys` | 73 | 73 | ✅ |
| `silver/support_tickets` | 1,000 | 1,000 | ✅ |
| `silver/usage_events` | 40,956 | 40,956 | ✅ |

## Cassandra (filas por tabla)

| Tabla | Antes | Después | Igual |
|---|---:|---:|:-:|
| `cost_anomalies_by_month` | 43 | 43 | ✅ |
| `cost_anomaly_mart` | 11,050 | 11,050 | ✅ |
| `genai_tokens_by_org_date` | 1,131 | 1,131 | ✅ |
| `org_daily_usage_by_service` | 11,050 | 11,050 | ✅ |
| `revenue_by_month` | 3 | 3 | ✅ |
| `revenue_by_org_month` | 240 | 240 | ✅ |
| `tickets_by_org_date` | 984 | 984 | ✅ |
| `tickets_by_severity_date` | 364 | 364 | ✅ |
| `top_services_by_org_14d` | 15,599 | 15,599 | ✅ |

## Unicidad de claves naturales (después)

| Dataset | Clave | Duplicados |
|---|---|---:|
| `silver/usage_events` | event_id | 0 |
| `silver/dim_users` | user_id | 0 |
| `silver/support_tickets` | ticket_id | 0 |
| `silver/billing_monthly` | invoice_id | 0 |
| `gold/org_daily_usage_by_service` | org_id, usage_date, service | 0 |
| `gold/revenue_by_org_month` | org_id, month | 0 |
| `gold/tickets_by_org_date` | org_id, date, severity | 0 |
| `gold/genai_tokens_by_org_date` | org_id, date | 0 |
| `gold/cost_anomaly_mart` | org_id, usage_date, service | 0 |
