# Perfil de Landing (dataset oficial)

Generado por `python -m cloud_analytics.cli profile`. Nulos cuentan también tokens nulos ('', N/A).

## Fuentes batch

| Fuente | Filas | Filas con error de cast | Columnas con nulos |
|---|---:|---:|---|
| customers_orgs | 80 | 0 | nps_score (11) |
| users | 800 | 0 | last_login (139) |
| resources | 400 | 0 | tags_json (83) |
| support_tickets | 1,000 | 0 | resolved_at (240), csat (254) |
| marketing_touches | 1,500 | 0 | - |
| nps_surveys | 92 | 0 | nps_score (19), comment (10) |
| billing_monthly | 240 | 0 | credits (137) |

## Eventos de uso (`usage_events_stream/*.jsonl`)

- 43,200 eventos en 120 fragmentos; 43,200 `event_id` distintos
- Rango temporal: 2025-07-03 00:02:00 → 2025-08-31 23:58:00
- **El primer fragmento ya cubre 2025-07-03 00:08:00 → 2025-08-31 16:32:00**: los fragmentos no siguen el orden del tiempo de evento
- Retraso respecto del máximo visto en fragmentos previos (horas): p50=712.9, p90=1293.5, p99=1423.6, máx=1439.9
- Eventos con retraso > 1 h / 24 h / 7 d / 30 d: {'gt_1h': 42801, 'gt_24h': 42118, 'gt_168h': 37831, 'gt_720h': 21421}
- schema_version: {'1': 10800, '2': 32400}; primer evento v2: 2025-07-18 00:01:00
- `value` nulo: 877; `value` como texto: 1,309; `unit` nulo con `value`: 2,038
- `cost_usd_increment` < -0.01: 211; cuantiles p1/p50/p99/máx: [0.0, 1.0004, 16.4675, 317.4308]
- Servicios: {'storage': 7614, 'database': 7419, 'networking': 6921, 'analytics': 4590, 'compute': 12498, 'genai': 4158}
- Regiones: {'us-west': 6384, 'eu-central': 4410, 'us-east': 7566, 'ap-northeast': 7773, 'ap-south': 5943, 'sa-east': 6270, 'eu-west': 4854}
- Unidades: {'gb_hours': 12342, 'hours': 10187, 'None': 2075, 'count': 18596}
