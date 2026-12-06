# Guion del video explicativo

Versión 1.0 · 2026-12-07 · Duración objetivo: 10 a 12 minutos

La consigna (§7.5) pide un recorrido basado en la presentación y en la solución, que muestre el pipeline y los resultados del ETL, el streaming y el serving. El video lo graba el alumno; este documento es el guion.

**Formato**: grabación de pantalla a 1080p, con la terminal a ≥ 16 pt y narración en vivo. La corrida grabada es una corrida limpia real (`make reset && make data && make evidence`). Las esperas largas se aceleran en la edición, con un rótulo que lo indique.

| # | Tiempo | Pantalla | Narración (resumen) |
|---|---|---|---|
| 1 | 0:00-0:45 | Slide 1-2 (problema) | Quién soy, qué problema de negocio resolvemos y para quién: FinOps, Soporte y Producto/GenAI |
| 2 | 0:45-2:00 | Slide de arquitectura (diagrama) | Lambda: Landing → Bronze → Silver → Gold → Cassandra; el speed layer; por qué Parquet y Cassandra |
| 3 | 2:00-2:45 | Repo en el editor: estructura, `config/pipeline.yaml`, `DECISIONS.md` | Configuración externa, sin secretos, decisiones registradas como ADR |
| 4 | 2:45-3:30 | Terminal: `make reset && make data` | Landing inmutable verificada por hash |
| 5 | 3:30-5:30 | Terminal: `make pipeline` + `make logs` en paralelo | Bronze batch; streaming con micro-batches, watermark y dedupe; speed layer escribiendo en Cassandra; reconcile; Silver con quarantine; Gold; analítica; carga; consultas |
| 6 | 5:30-6:30 | `evidence/data_quality/dq_report.md`, una muestra de quarantine | Reglas, motivo de rechazo, flags vs quarantine |
| 7 | 6:30-8:30 | `make cqlsh`: Q1 a Q5 en vivo | Cada consulta con su tabla query-first: partition key, clustering y resultado |
| 8 | 8:30-9:15 | `evidence/analytics/anomaly_evaluation.json` y slide de resultados | Método MAD, evaluación por inyección, precisión y recall, limitación del ruido |
| 9 | 9:15-10:00 | `make idempotency` → `evidence/idempotency.md` | Re-ejecución sin duplicados |
| 10 | 10:00-10:45 | `evidence/lineage.md` (mermaid) y un manifiesto de run | Metadatos, linaje y observabilidad |
| 11 | 10:45-11:30 | Slide de cierre | Resultados, limitaciones (AstraDB, ruido, ARS/EUR) y próximos pasos del backlog |

## Checklist antes de publicar

- [ ] No aparece ningún secreto en pantalla (`config/.env`, tokens de Astra).
- [ ] Se ve el comando y su resultado en cada paso del pipeline.
- [ ] Se muestran las 5 consultas con resultados reales.
- [ ] Los números narrados coinciden con `evidence/` de la misma corrida.
- [ ] El link del video queda en la presentación y en el README.
