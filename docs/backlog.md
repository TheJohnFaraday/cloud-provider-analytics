# Backlog priorizado y congelamiento de alcance

Versión 1.0 · 2026-12-07

La consigna (§6.2 y §6.6) pide clasificar en **obligatorio**, **deseable** y **fuera de alcance**. El alcance quedó congelado: lo deseable no debe poner en riesgo el end-to-end, la reproducibilidad ni los mínimos de la entrega final.

## Obligatorio (requisitos de la entrega final): estado

| Ítem | Estado | Evidencia |
|---|---|---|
| Batch de los 7 maestros a Bronze (tipado, columnas técnicas, dedupe) | Hecho | `evidence/lake_inventory.md` |
| Streaming con esquema, watermark, dedupe, late data y checkpoint | Hecho | `evidence/streaming/`, `evidence/idempotency.md` |
| Silver de eventos y maestros con quarantine | Hecho | `evidence/data_quality/` |
| Features (6) y compatibilidad v1/v2 | Hecho | `docs/diccionario_de_datos.md` |
| Marts Gold de FinOps, Soporte y Producto | Hecho | `evidence/lake_inventory.md` |
| Keyspace y tablas query-first; 5 consultas con CQL y resultados | Hecho | `evidence/queries/` |
| Analítica: detector de anomalías con métricas | Hecho | `evidence/analytics/anomaly_evaluation.json` |
| Idempotencia demostrada | Hecho | `evidence/idempotency.md` |
| Gobierno: calidad, metadatos, linaje, seguridad y observabilidad | Hecho | `docs/gobierno.md` |
| Configuración externa, manejo de errores, pruebas, limpieza/reinicio | Hecho | `config/`, `tests/`, `make clean` / `make reset` |
| README Quickstart validado desde un entorno limpio | Hecho (Docker) | `README.md` |
| Presentación ejecutiva y guion del video | Hecho (material); **grabar el video y ensayar la defensa queda a cargo del alumno** | `docs/presentacion/`, `docs/video_guion.md`, `docs/defensa.md` |

## Deseable (post-MVP, ordenado por valor/esfuerzo)

| # | Ítem | Valor | Riesgo si se hace antes del cierre |
|---|---|---|---|
| D1 | **Validar el camino AstraDB** con una base real (notebook de Colab): carga, 5 consultas y tiempos | Cumple el objetivo original de E1 en la nube | Bajo: no toca el código, solo credenciales |
| D2 | Validar con FinOps la semántica de `subtotal` en ARS/EUR (ADR-018) | Evita subestimar el revenue en monedas no USD | Nulo |
| D3 | Compactación periódica de `bronze/usage_events` (archivos chicos por micro-batch) | Menos archivos en Bronze | Bajo |
| D4 | Bucket mensual en la partition key de `org_daily_usage_by_service` y `cost_anomaly_mart` para historias de años | Particiones acotadas en Cassandra | Medio: cambia consultas |
| D5 | Detector de anomalías online en el speed layer (estado por org/servicio) | Alertas en near real-time | Medio |
| D6 | Alertas sobre tasas DQ y volumen (exportar manifiestos a OTEL o Prometheus) | Observabilidad activa | Bajo |
| D7 | Spark Cassandra Connector para volúmenes > 10⁶ filas por carga | Throughput | Bajo |
| D8 | Dashboard (Grafana o Superset) sobre las tablas de serving | Consumo por usuarios de negocio | Bajo |
| D9 | CI (GitHub Actions) con `make test` y una corrida reducida del pipeline | Regresiones | Bajo |

## Fuera de alcance

- Broker real (Kafka / Kinesis): la consigna simula el streaming con archivos JSONL.
- Catálogo o linaje de terceros (OpenLineage/Marquez, Atlas, DataHub): reemplazado por manifiestos propios (ADR-021).
- Formatos de tabla transaccionales (Delta/Iceberg/Hudi): la consigna fija Parquet.
- Multi-tenant security a nivel fila y cifrado propio en reposo (lo provee AstraDB).
- Modelos de ML supervisados: no hay etiquetas de anomalías en el dataset.
