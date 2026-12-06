# Reporte de calidad (Silver)

Una fila por regla. `quarantine` bloquea el registro; `flag` lo conserva marcado (`dq_<regla>`).

| Tabla | Regla | Acción | Fallas | Revisados | Tasa | Descripción |
|---|---|---|---:|---:|---:|---|
| dim_orgs | `org_id_not_null` | quarantine | 0 | 80 | 0.000% | natural key present |
| dim_orgs | `nps_in_range` | flag | 1 | 80 | 1.250% | nps_score within [-100,100]; out of range is nulled |
| dim_orgs | `plan_tier_known` | flag | 0 | 80 | 0.000% | plan tier maps to the catalogue |
| dim_users | `user_id_not_null` | quarantine | 0 | 800 | 0.000% |  |
| dim_users | `org_id_exists` | quarantine | 0 | 800 | 0.000% | user belongs to a known org |
| dim_resources | `resource_id_not_null` | quarantine | 0 | 400 | 0.000% |  |
| dim_resources | `service_known` | quarantine | 0 | 400 | 0.000% | service maps to the catalogue |
| dim_resources | `region_known` | flag | 0 | 400 | 0.000% | region maps to the catalogue |
| usage_events | `event_id_not_null` | quarantine | 0 | 43,200 | 0.000% | natural key present |
| usage_events | `org_id_exists` | quarantine | 0 | 43,200 | 0.000% | org_id found in dim_orgs (current) |
| usage_events | `service_known` | quarantine | 0 | 43,200 | 0.000% | service normalized or derived from resource |
| usage_events | `value_parseable` | quarantine | 0 | 43,200 | 0.000% | value castable to number |
| usage_events | `unit_not_null_when_value` | quarantine | 2,038 | 43,200 | 4.718% | unit must be present whenever value exists |
| usage_events | `cost_not_null` | quarantine | 0 | 43,200 | 0.000% | cost_usd_increment present and numeric |
| usage_events | `cost_min_threshold` | quarantine | 211 | 43,200 | 0.488% | cost_usd_increment >= -0.01; lower values are a negative-cost anomaly |
| usage_events | `schema_version_known` | quarantine | 0 | 43,200 | 0.000% | schema_version in {1,2} |
| usage_events | `region_known` | flag | 0 | 40,956 | 0.000% | region normalized or derived from resource |
| usage_events | `value_present` | flag | 873 | 40,956 | 2.132% | measurement missing in source (null-like token); cost is still valid |
| usage_events | `small_negative_cost` | flag | 5 | 40,956 | 0.012% | tolerated rounding adjustment in [-0.01, 0) |
| support_tickets | `ticket_id_not_null` | quarantine | 0 | 1,000 | 0.000% |  |
| support_tickets | `org_id_exists` | quarantine | 0 | 1,000 | 0.000% |  |
| support_tickets | `severity_known` | quarantine | 0 | 1,000 | 0.000% | severity in low/medium/high/critical |
| support_tickets | `created_at_parseable` | quarantine | 0 | 1,000 | 0.000% |  |
| support_tickets | `resolved_after_created` | quarantine | 0 | 1,000 | 0.000% | resolved_at >= created_at |
| support_tickets | `csat_in_range` | flag | 40 | 1,000 | 4.000% | csat within [1,5]; out of range is nulled |
| support_tickets | `sla_from_source` | flag | 0 | 1,000 | 0.000% | sla_breached missing in source, recomputed from SLA policy |
| billing_monthly | `invoice_id_not_null` | quarantine | 0 | 240 | 0.000% |  |
| billing_monthly | `org_id_exists` | quarantine | 0 | 240 | 0.000% |  |
| billing_monthly | `month_parseable` | quarantine | 0 | 240 | 0.000% |  |
| billing_monthly | `subtotal_non_negative` | quarantine | 0 | 240 | 0.000% | subtotal present and >= 0 |
| billing_monthly | `fx_available` | quarantine | 0 | 240 | 0.000% | FX rate from invoice or currency/month average |
| billing_monthly | `taxes_present` | flag | 0 | 240 | 0.000% | taxes missing in source, imputed as 0 |
| billing_monthly | `subtotal_sign_ok` | flag | 13 | 240 | 5.417% | negative subtotal with positive taxes: sign corrected |
| billing_monthly | `usd_rate_is_one` | flag | 160 | 240 | 66.667% | USD invoice with exchange_rate_to_usd != 1 in source; forced to 1.0 |
| nps_surveys | `org_id_exists` | quarantine | 0 | 92 | 0.000% |  |
| nps_surveys | `survey_date_parseable` | quarantine | 0 | 92 | 0.000% |  |
| nps_surveys | `nps_score_present` | quarantine | 19 | 92 | 20.652% | survey without score |
| nps_surveys | `nps_score_in_range` | quarantine | 0 | 92 | 0.000% | nps_score in [-100,100] |
| marketing_touches | `touch_id_not_null` | quarantine | 0 | 1,500 | 0.000% |  |
| marketing_touches | `org_id_exists` | quarantine | 0 | 1,500 | 0.000% |  |
| marketing_touches | `converted_parseable` | flag | 0 | 1,500 | 0.000% | converted is a boolean |

## Muestras de quarantine

- `nps_surveys`: 19 registros; reglas: nps_score_present; muestra en [`quarantine_samples/nps_surveys.csv`](quarantine_samples/nps_surveys.csv)
- `usage_events`: 2,244 registros; reglas: cost_min_threshold, unit_not_null_when_value; muestra en [`quarantine_samples/usage_events.csv`](quarantine_samples/usage_events.csv)
- `usage_events_stream`: 0 registros; reglas: ; muestra en [`quarantine_samples/usage_events_stream.csv`](quarantine_samples/usage_events_stream.csv)
