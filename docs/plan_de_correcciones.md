# Plan de correcciones posterior a la primera entrega

Versión 1.0 · 2026-12-07

La primera entrega (diseño y fundación, calificada con 10) se conserva en [`entregas/entrega1_diseno_y_fundacion.pdf`](entregas/entrega1_diseno_y_fundacion.pdf). Este plan registra qué se corrigió al implementar, con prioridad, responsable, fecha objetivo y evidencia esperada (§5.6 de la consigna). Las fechas objetivo corresponden al calendario 2C 2026: segunda entrega el 16/11 y final el 07/12.

- Prioridad: **P1** afecta correctitud o requisitos mínimos; **P2** afecta calidad o claridad; **P3** es actualización documental.
- Responsable: Juan Ignacio Fernández Dinardo (JIFD), único integrante desde E2 (ADR-022).

| # | Hallazgo en E1 | Corrección | Prio. | Resp. | Fecha obj. | Evidencia | Estado |
|---|---|---|---|---|---|---|---|
| 1 | Supuesto 2: "eventos ordenados, desorden < 1 h → watermark 1 h" | Se midió el desorden real: los fragmentos no siguen el orden temporal (retraso máximo 1 440 h). Watermark de 61 días parametrizado, con reconciliación batch como red de seguridad | P1 | JIFD | 16/11 | `evidence/profiling/landing_profile.md`, ADR-008/009 | Hecho |
| 2 | Validación `cost_increment > 0` | La consigna pide `>= -0.01`: valores en [-0.01, 0) tolerados con flag; menores a -0.01 a quarantine como anomalía de costo negativo | P1 | JIFD | 16/11 | `dq_report.md` (`cost_min_threshold`, `small_negative_cost`), ADR-010 | Hecho |
| 3 | Validación `nps > 0` | El dataset trae índice NPS (−100..100); rango corregido | P1 | JIFD | 16/11 | `dq_report.md` (`nps_score_in_range`), ADR-010 | Hecho |
| 4 | Anomalías con "z-score en ventana de 1 h" en Silver | Detector diario en Gold (mediana móvil + log-ratio + MAD), comparado con z-score y percentil y evaluado por inyección | P1 | JIFD | 07/12 | `evidence/analytics/anomaly_evaluation.json`, ADR-011 | Hecho |
| 5 | Evolución de esquema con `mergeSchema=true` | Esquema explícito superconjunto v1+v2 (JSON con esquema no usa mergeSchema); NULL = "no medido" | P2 | JIFD | 16/11 | `tests/test_gold.py`, ADR-014 | Hecho |
| 6 | PK de Cassandra del diagrama de serving | `top_services_by_org_14d` precalculada (Cassandra no ordena por agregados); clustering `(severity, date)` en tickets; tablas de plataforma para Q3/Q4 | P1 | JIFD | 07/12 | `cql/schema.cql`, `docs/serving_model.md`, ADR-016 | Hecho |
| 7 | Diagrama: tickets y billing en el camino batch con nombres `bronze/tickets`, `bronze/billing` | Nombres reales (`support_tickets`, `billing_monthly`) y capas Silver/Gold reales; diagrama v2 versionado y fechado | P2 | JIFD | 16/11 | `docs/arquitectura.md` | Hecho |
| 8 | Entorno: solo Colab + AstraDB | Entorno validado Docker (Spark local + Cassandra 4.1) y Colab + AstraDB soportado por configuración | P1 | JIFD | 16/11 | `infra/`, `notebooks/colab_astradb_quickstart.ipynb`, ADR-003 | Hecho (Astra sin validar, ver backlog) |
| 9 | Colab free con "15 GB de RAM" | El free tier de Colab ofrece ~12-13 GB de RAM según disponibilidad; no se fija un número porque varía | P3 | JIFD | 16/11 | `docs/arquitectura.md` §Recursos | Hecho |
| 10 | Precios (Colab Pro USD 10, GCS USD 0,020/GB, Astra 80 GB / 20 M ops) | Los valores son de 2025 y los planes cambiaron: se reemplazan por "verificar precio vigente" y la solución no depende de servicios pagos (Docker local) | P3 | JIFD | 07/12 | `docs/arquitectura.md` §Recursos | Hecho |
| 11 | Volumen asumido "~500 K eventos/día" | Dataset real: 43 200 eventos en 60 días. La arquitectura escala por particionado, pero la evidencia se reporta con el volumen real | P2 | JIFD | 16/11 | `evidence/lake_inventory.md` | Hecho |
| 12 | Sin gobierno concreto (owners, linaje, accesos) | RACI, catálogo con clasificación, linaje generado y seudonimización de PII | P1 | JIFD | 07/12 | `docs/gobierno.md`, `evidence/lineage.md`, `evidence/catalog.json` | Hecho |
| 13 | Idempotencia descrita pero no demostrada | `idempotency-check`: re-ejecución completa con conteos antes/después en el lake y en Cassandra, más unicidad de claves | P1 | JIFD | 16/11 | `evidence/idempotency.md` | Hecho |
