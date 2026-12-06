# Linaje (generado desde data/_meta/lineage.jsonl)

Cada arista es un hecho registrado por un job exitoso (`RunContext`), no un dibujo manual.

```mermaid
flowchart LR
  cassandra___cloud_analytics["cassandra://cloud_analytics"]
  data_lake_bronze_billing_monthly["bronze/billing_monthly"]
  data_lake_bronze_customers_orgs["bronze/customers_orgs"]
  data_lake_bronze_marketing_touches["bronze/marketing_touches"]
  data_lake_bronze_nps_surveys["bronze/nps_surveys"]
  data_lake_bronze_resources["bronze/resources"]
  data_lake_bronze_support_tickets["bronze/support_tickets"]
  data_lake_bronze_usage_events["bronze/usage_events"]
  data_lake_bronze_usage_events_backfill["bronze/usage_events_backfill"]
  data_lake_bronze_users["bronze/users"]
  data_lake_gold_anomaly_model_metrics["gold/anomaly_model_metrics"]
  data_lake_gold_cost_anomaly_mart["gold/cost_anomaly_mart"]
  data_lake_gold_genai_tokens_by_org_date["gold/genai_tokens_by_org_date"]
  data_lake_gold_org_daily_usage_by_service["gold/org_daily_usage_by_service"]
  data_lake_gold_revenue_by_month["gold/revenue_by_month"]
  data_lake_gold_revenue_by_org_month["gold/revenue_by_org_month"]
  data_lake_gold_tickets_by_org_date["gold/tickets_by_org_date"]
  data_lake_gold_tickets_by_severity_date["gold/tickets_by_severity_date"]
  data_lake_gold_top_services_by_org_14d["gold/top_services_by_org_14d"]
  data_lake_quarantine_nps_surveys["quarantine/nps_surveys"]
  data_lake_quarantine_usage_events["quarantine/usage_events"]
  data_lake_quarantine_usage_events_stream["quarantine/usage_events_stream"]
  data_lake_silver_billing_monthly["silver/billing_monthly"]
  data_lake_silver_dim_orgs["silver/dim_orgs"]
  data_lake_silver_dim_resources["silver/dim_resources"]
  data_lake_silver_dim_users["silver/dim_users"]
  data_lake_silver_marketing_touches["silver/marketing_touches"]
  data_lake_silver_nps_surveys["silver/nps_surveys"]
  data_lake_silver_support_tickets["silver/support_tickets"]
  data_lake_silver_usage_events["silver/usage_events"]
  data_landing_billing_monthly_csv["landing/billing_monthly.csv"]
  data_landing_customers_orgs_csv["landing/customers_orgs.csv"]
  data_landing_marketing_touches_csv["landing/marketing_touches.csv"]
  data_landing_nps_surveys_csv["landing/nps_surveys.csv"]
  data_landing_resources_csv["landing/resources.csv"]
  data_landing_support_tickets_csv["landing/support_tickets.csv"]
  data_landing_usage_events_stream["landing/usage_events_stream"]
  data_landing_users_csv["landing/users.csv"]
  data_lake_bronze_billing_monthly -->|silver| data_lake_silver_billing_monthly
  data_lake_bronze_customers_orgs -->|silver| data_lake_silver_dim_orgs
  data_lake_bronze_marketing_touches -->|silver| data_lake_silver_marketing_touches
  data_lake_bronze_nps_surveys -->|silver| data_lake_quarantine_nps_surveys
  data_lake_bronze_nps_surveys -->|silver| data_lake_silver_nps_surveys
  data_lake_bronze_resources -->|silver| data_lake_silver_dim_resources
  data_lake_bronze_support_tickets -->|silver| data_lake_silver_support_tickets
  data_lake_bronze_usage_events -->|bronze_reconcile| data_lake_bronze_usage_events_backfill
  data_lake_bronze_usage_events -->|silver| data_lake_quarantine_usage_events
  data_lake_bronze_usage_events -->|silver| data_lake_silver_usage_events
  data_lake_bronze_users -->|silver| data_lake_silver_dim_users
  data_lake_gold_cost_anomaly_mart -->|serving_load| cassandra___cloud_analytics
  data_lake_gold_cost_anomaly_mart -->|analytics_anomaly_eval| data_lake_gold_anomaly_model_metrics
  data_lake_gold_genai_tokens_by_org_date -->|serving_load| cassandra___cloud_analytics
  data_lake_gold_org_daily_usage_by_service -->|serving_load| cassandra___cloud_analytics
  data_lake_gold_org_daily_usage_by_service -->|analytics_anomaly_eval| data_lake_gold_anomaly_model_metrics
  data_lake_gold_org_daily_usage_by_service -->|gold| data_lake_gold_cost_anomaly_mart
  data_lake_gold_org_daily_usage_by_service -->|gold| data_lake_gold_revenue_by_org_month
  data_lake_gold_org_daily_usage_by_service -->|gold| data_lake_gold_top_services_by_org_14d
  data_lake_gold_revenue_by_month -->|serving_load| cassandra___cloud_analytics
  data_lake_gold_revenue_by_org_month -->|serving_load| cassandra___cloud_analytics
  data_lake_gold_revenue_by_org_month -->|gold| data_lake_gold_revenue_by_month
  data_lake_gold_tickets_by_org_date -->|serving_load| cassandra___cloud_analytics
  data_lake_gold_tickets_by_severity_date -->|serving_load| cassandra___cloud_analytics
  data_lake_gold_top_services_by_org_14d -->|serving_load| cassandra___cloud_analytics
  data_lake_silver_billing_monthly -->|gold| data_lake_gold_revenue_by_org_month
  data_lake_silver_dim_orgs -->|silver| data_lake_quarantine_nps_surveys
  data_lake_silver_dim_orgs -->|silver| data_lake_quarantine_usage_events
  data_lake_silver_dim_orgs -->|silver| data_lake_silver_billing_monthly
  data_lake_silver_dim_orgs -->|silver| data_lake_silver_dim_users
  data_lake_silver_dim_orgs -->|silver| data_lake_silver_marketing_touches
  data_lake_silver_dim_orgs -->|silver| data_lake_silver_nps_surveys
  data_lake_silver_dim_orgs -->|silver| data_lake_silver_support_tickets
  data_lake_silver_dim_orgs -->|silver| data_lake_silver_usage_events
  data_lake_silver_dim_resources -->|silver| data_lake_quarantine_usage_events
  data_lake_silver_dim_resources -->|silver| data_lake_silver_usage_events
  data_lake_silver_support_tickets -->|gold| data_lake_gold_tickets_by_org_date
  data_lake_silver_support_tickets -->|gold| data_lake_gold_tickets_by_severity_date
  data_lake_silver_usage_events -->|gold| data_lake_gold_genai_tokens_by_org_date
  data_lake_silver_usage_events -->|gold| data_lake_gold_org_daily_usage_by_service
  data_landing_billing_monthly_csv -->|bronze_batch| data_lake_bronze_billing_monthly
  data_landing_customers_orgs_csv -->|bronze_batch| data_lake_bronze_customers_orgs
  data_landing_marketing_touches_csv -->|bronze_batch| data_lake_bronze_marketing_touches
  data_landing_nps_surveys_csv -->|bronze_batch| data_lake_bronze_nps_surveys
  data_landing_resources_csv -->|bronze_batch| data_lake_bronze_resources
  data_landing_support_tickets_csv -->|bronze_batch| data_lake_bronze_support_tickets
  data_landing_usage_events_stream -->|bronze_stream| data_lake_bronze_usage_events
  data_landing_usage_events_stream -->|bronze_reconcile| data_lake_bronze_usage_events_backfill
  data_landing_usage_events_stream -->|bronze_stream| data_lake_quarantine_usage_events_stream
  data_landing_users_csv -->|bronze_batch| data_lake_bronze_users
```

| Origen | Destino | Job |
|---|---|---|
| `data/lake/bronze/billing_monthly` | `data/lake/silver/billing_monthly` | silver |
| `data/lake/bronze/customers_orgs` | `data/lake/silver/dim_orgs` | silver |
| `data/lake/bronze/marketing_touches` | `data/lake/silver/marketing_touches` | silver |
| `data/lake/bronze/nps_surveys` | `data/lake/quarantine/nps_surveys` | silver |
| `data/lake/bronze/nps_surveys` | `data/lake/silver/nps_surveys` | silver |
| `data/lake/bronze/resources` | `data/lake/silver/dim_resources` | silver |
| `data/lake/bronze/support_tickets` | `data/lake/silver/support_tickets` | silver |
| `data/lake/bronze/usage_events` | `data/lake/bronze/usage_events_backfill` | bronze_reconcile |
| `data/lake/bronze/usage_events` | `data/lake/quarantine/usage_events` | silver |
| `data/lake/bronze/usage_events` | `data/lake/silver/usage_events` | silver |
| `data/lake/bronze/users` | `data/lake/silver/dim_users` | silver |
| `data/lake/gold/cost_anomaly_mart` | `cassandra://cloud_analytics` | serving_load |
| `data/lake/gold/cost_anomaly_mart` | `data/lake/gold/anomaly_model_metrics` | analytics_anomaly_eval |
| `data/lake/gold/genai_tokens_by_org_date` | `cassandra://cloud_analytics` | serving_load |
| `data/lake/gold/org_daily_usage_by_service` | `cassandra://cloud_analytics` | serving_load |
| `data/lake/gold/org_daily_usage_by_service` | `data/lake/gold/anomaly_model_metrics` | analytics_anomaly_eval |
| `data/lake/gold/org_daily_usage_by_service` | `data/lake/gold/cost_anomaly_mart` | gold |
| `data/lake/gold/org_daily_usage_by_service` | `data/lake/gold/revenue_by_org_month` | gold |
| `data/lake/gold/org_daily_usage_by_service` | `data/lake/gold/top_services_by_org_14d` | gold |
| `data/lake/gold/revenue_by_month` | `cassandra://cloud_analytics` | serving_load |
| `data/lake/gold/revenue_by_org_month` | `cassandra://cloud_analytics` | serving_load |
| `data/lake/gold/revenue_by_org_month` | `data/lake/gold/revenue_by_month` | gold |
| `data/lake/gold/tickets_by_org_date` | `cassandra://cloud_analytics` | serving_load |
| `data/lake/gold/tickets_by_severity_date` | `cassandra://cloud_analytics` | serving_load |
| `data/lake/gold/top_services_by_org_14d` | `cassandra://cloud_analytics` | serving_load |
| `data/lake/silver/billing_monthly` | `data/lake/gold/revenue_by_org_month` | gold |
| `data/lake/silver/dim_orgs` | `data/lake/quarantine/nps_surveys` | silver |
| `data/lake/silver/dim_orgs` | `data/lake/quarantine/usage_events` | silver |
| `data/lake/silver/dim_orgs` | `data/lake/silver/billing_monthly` | silver |
| `data/lake/silver/dim_orgs` | `data/lake/silver/dim_users` | silver |
| `data/lake/silver/dim_orgs` | `data/lake/silver/marketing_touches` | silver |
| `data/lake/silver/dim_orgs` | `data/lake/silver/nps_surveys` | silver |
| `data/lake/silver/dim_orgs` | `data/lake/silver/support_tickets` | silver |
| `data/lake/silver/dim_orgs` | `data/lake/silver/usage_events` | silver |
| `data/lake/silver/dim_resources` | `data/lake/quarantine/usage_events` | silver |
| `data/lake/silver/dim_resources` | `data/lake/silver/usage_events` | silver |
| `data/lake/silver/support_tickets` | `data/lake/gold/tickets_by_org_date` | gold |
| `data/lake/silver/support_tickets` | `data/lake/gold/tickets_by_severity_date` | gold |
| `data/lake/silver/usage_events` | `data/lake/gold/genai_tokens_by_org_date` | gold |
| `data/lake/silver/usage_events` | `data/lake/gold/org_daily_usage_by_service` | gold |
| `data/landing/billing_monthly.csv` | `data/lake/bronze/billing_monthly` | bronze_batch |
| `data/landing/customers_orgs.csv` | `data/lake/bronze/customers_orgs` | bronze_batch |
| `data/landing/marketing_touches.csv` | `data/lake/bronze/marketing_touches` | bronze_batch |
| `data/landing/nps_surveys.csv` | `data/lake/bronze/nps_surveys` | bronze_batch |
| `data/landing/resources.csv` | `data/lake/bronze/resources` | bronze_batch |
| `data/landing/support_tickets.csv` | `data/lake/bronze/support_tickets` | bronze_batch |
| `data/landing/usage_events_stream` | `data/lake/bronze/usage_events` | bronze_stream |
| `data/landing/usage_events_stream` | `data/lake/bronze/usage_events_backfill` | bronze_reconcile |
| `data/landing/usage_events_stream` | `data/lake/quarantine/usage_events_stream` | bronze_stream |
| `data/landing/users.csv` | `data/lake/bronze/users` | bronze_batch |
