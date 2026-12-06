# Inventario del Data Lake

Generado por `python -m cloud_analytics.cli report` a partir de los archivos Parquet existentes.

| Zona | Tabla | Filas | Archivos | Tamaño | Particiones | Particionado por | Owner |
|---|---|---:|---:|---:|---:|---|---|
| bronze | `billing_monthly` | 240 | 1 | 12.2 KB | 1 | ingest_date | Data Engineering (ingesta) |
| bronze | `customers_orgs` | 80 | 1 | 7.0 KB | 1 | ingest_date | Data Engineering (ingesta) |
| bronze | `marketing_touches` | 1,500 | 1 | 22.8 KB | 1 | ingest_date | Data Engineering (ingesta) |
| bronze | `nps_surveys` | 92 | 1 | 4.0 KB | 1 | ingest_date | Data Engineering (ingesta) |
| bronze | `resources` | 400 | 1 | 11.8 KB | 1 | ingest_date | Data Engineering (ingesta) |
| bronze | `support_tickets` | 1,000 | 1 | 18.8 KB | 1 | ingest_date | Data Engineering (ingesta) |
| bronze | `usage_events` | 43,200 | 1800 | 12.2 MB | 60 | event_date | Data Engineering (ingesta) |
| bronze | `users` | 800 | 1 | 23.5 KB | 1 | ingest_date | Data Engineering (ingesta) |
| silver | `billing_monthly` | 240 | 1 | 17.2 KB | 0 | - | Data Engineering (conformado) |
| silver | `dim_orgs` | 80 | 1 | 12.3 KB | 0 | - | Data Engineering (conformado) |
| silver | `dim_resources` | 400 | 1 | 10.4 KB | 0 | - | Data Engineering (conformado) |
| silver | `dim_users` | 800 | 1 | 67.1 KB | 0 | - | Data Engineering (conformado) |
| silver | `marketing_touches` | 1,500 | 1 | 23.7 KB | 0 | - | Data Engineering (conformado) |
| silver | `nps_surveys` | 73 | 1 | 4.5 KB | 0 | - | Data Engineering (conformado) |
| silver | `support_tickets` | 1,000 | 1 | 22.1 KB | 0 | - | Data Engineering (conformado) |
| silver | `usage_events` | 40,956 | 60 | 2.6 MB | 60 | event_date | Data Engineering (conformado) |
| gold | `anomaly_model_metrics` | 3 | 1 | 2.6 KB | 0 | - | FinOps |
| gold | `cost_anomaly_mart` | 11,050 | 2 | 525.4 KB | 2 | usage_month | FinOps |
| gold | `genai_tokens_by_org_date` | 1,131 | 1 | 32.2 KB | 0 | - | Producto/Usage |
| gold | `org_daily_usage_by_service` | 11,050 | 2 | 284.3 KB | 2 | usage_month | FinOps |
| gold | `revenue_by_month` | 3 | 1 | 2.2 KB | 0 | - | FinOps |
| gold | `revenue_by_org_month` | 240 | 1 | 12.2 KB | 0 | - | FinOps |
| gold | `tickets_by_org_date` | 984 | 1 | 8.5 KB | 0 | - | Soporte |
| gold | `tickets_by_severity_date` | 364 | 1 | 5.8 KB | 0 | - | Soporte |
| gold | `top_services_by_org_14d` | 15,599 | 2 | 106.9 KB | 2 | as_of_month | FinOps |
| quarantine | `nps_surveys` | 19 | 1 | 3.7 KB | 0 | - | Data Engineering (calidad) |
| quarantine | `usage_events` | 2,244 | 1 | 125.1 KB | 0 | - | Data Engineering (calidad) |
| quarantine | `usage_events_stream` | 0 | 30 | 62.4 KB | 0 | - | Data Engineering (calidad) |

Total: 28 datasets, 1918 archivos, 16.2 MB.
