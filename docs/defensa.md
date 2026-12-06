# Demostración y defensa oral

Versión 1.0 · 2026-12-07 · Evaluación final, modalidad remota (consigna §7.5 y §8.4)

## 1. Preparación (día anterior)

1. Clonar el repo en una carpeta nueva y seguir el Quickstart al pie de la letra: `make build && make up && make reset && make data && make evidence`. Así se valida el README desde un entorno limpio y quedan imágenes y Cassandra listas.
2. Dejar Cassandra levantada (`make up`) con el keyspace cargado.
3. Abrir de antemano: la presentación, `evidence/queries/summary.json`, `evidence/lineage.md` renderizado, una terminal en la raíz del repo y otra con `make logs`.
4. Verificar audio, pantalla compartida y tamaño de fuente de la terminal (≥ 16 pt).
5. Ensayar la demo completa cronometrada y repasar las preguntas de la sección 4.

## 2. Guion de la demo en vivo (≈ 10 min)

| # | Tiempo | Acción | Qué se muestra / se dice |
|---|---|---|---|
| 1 | 0:00 | `make help` y la estructura del repo | Una sola entrada (Makefile); estructura §8.1; config externa sin secretos |
| 2 | 0:45 | `make reset && make data` | Landing inmutable verificada por SHA-256 (`evidence/landing_integrity.json`) |
| 3 | 1:30 | `make pipeline` (corre ~1 min) | Mientras corre, `make logs`: logs JSON por job, micro-batches del streaming, upserts del speed layer |
| 4 | 4:00 | `evidence/streaming/summary_bronze_usage_events.json` y `progress_*.json` | Micro-batches, filas por batch, watermark; 0 eventos descartados por tardíos (ADR-008) |
| 5 | 5:00 | `evidence/data_quality/dq_report.md` | Reglas, quarantine con motivo, muestras |
| 6 | 6:00 | `make cqlsh` → Q1, Q2, Q3, Q4 y Q5 (copiar de `cql/queries.cql`) | Las 5 consultas desde Cassandra, con partición fija y sin `ALLOW FILTERING` |
| 7 | 8:00 | `make idempotency` (o mostrar `evidence/idempotency.md` si el tiempo apremia) | Re-ejecución sin duplicados: los conteos antes y después coinciden |
| 8 | 9:00 | `evidence/lineage.md` y un manifiesto de `data/_meta/runs/` | Linaje por salida, métricas y duración por job |

Si `make pipeline` tarda más de lo previsto, se sigue con el paso 5 sobre la evidencia de la corrida anterior y se vuelve al paso 6 cuando termine.

## 3. Plan B (consigna §8.4)

| Falla | Alternativa |
|---|---|
| Docker o la laptop no responde | Reiniciar Docker y seguir con la evidencia de `evidence/` y el video explicativo mientras tanto; tener una segunda máquina con el repo ya preparado |
| Cassandra no levanta | Mostrar `evidence/queries/cqlsh_output.txt` (salida real de cqlsh), `evidence/queries/Q*.txt` y `evidence/serving/load_report.json` |
| El pipeline falla a mitad de camino | Mostrar el manifiesto del job fallido en `data/_meta/runs/` (status `failed` y el error), correr `make step S=<paso>` y seguir con la evidencia |
| Sin conectividad o se corta la llamada | Reconectarse; el video explicativo cubre el recorrido completo |
| AstraDB | No forma parte de la demo (ver backlog D1). Si se pregunta, mostrar el notebook de Colab y ADR-003 |

La evidencia alternativa no reemplaza a la solución reproducible: el Quickstart se validó desde cero antes de la defensa.

## 4. Preguntas esperables y respuestas

**Arquitectura**

- *¿Por qué Lambda y no Kappa?* La consigna pide batch y streaming. Los maestros llegan como snapshots CSV y los eventos como flujo. El batch layer recalcula Silver y Gold sobre todo el histórico y corrige lo que el speed layer aproximó. Kappa obligaría a re-emitir los maestros como eventos (ADR-001).
- *¿Por qué Parquet y no Delta?* La consigna lo fija. La idempotencia que daría Delta se logra con `partitionOverwriteMode=dynamic`, staging + swap, checkpoints y upserts por clave primaria (ADR-004, ADR-006, ADR-015).
- *¿Qué cambia en producción?* Kafka en lugar de archivos, Spark en cluster (EMR, Dataproc o Databricks), object storage, AstraDB, orquestador (Airflow) y alertas sobre los manifiestos (backlog D6 y D9).

**Streaming**

- *¿Por qué el watermark es de 61 días y no de 2 horas como en E1?* El profiling mostró que los archivos de eventos no vienen ordenados por tiempo: hay eventos hasta 1.440 h detrás del máximo visto. Con 2 h se habría descartado gran parte del dataset. 61 días cubre todo el rango con 0 descartes, con un estado de ~43 k claves (pocos MB). En producción, con llegada ordenada, volvería a horas (ADR-008, `evidence/profiling/`).
- *¿Qué pasa con un evento que llega después del watermark?* El stream no lo deduplica, y `reconcile` lo recupera desde Landing comparando `event_id` (`bronze/usage_events_backfill`). Silver deduplica globalmente.
- *¿Cómo se garantiza exactly-once?* Checkpoint + sink de archivos con `_spark_metadata` (exactly-once en Bronze). El sink a Cassandra es at-least-once, pero idempotente porque son upserts por clave primaria.

**Calidad y gobierno**

- *¿Qué va a quarantine y qué solo se marca?* Va a quarantine lo que rompe el contrato de una métrica: sin `event_id`, org inexistente, costo nulo o menor a −0,01, valor no parseable, unidad faltante con valor presente. Se marca con flag lo recuperable: región desconocida, costo levemente negativo, CSAT o NPS fuera de rango (se anulan), impuestos faltantes (ADR-010).
- *¿Dónde está la PII?* `users.email` se pseudonimiza con SHA-256 + sal secreta en Silver y no llega a Gold ni a Cassandra. El catálogo clasifica cada columna (`evidence/catalog.json`).
- *¿Cómo se prueba la idempotencia?* `make idempotency` re-ejecuta todo y compara conteos y claves duplicadas por tabla (`evidence/idempotency.md`).

**Serving**

- *¿Por qué una tabla por consulta?* Cassandra solo resuelve eficientemente consultas sobre una partición. Cada tabla fija la partition key de la consulta y ordena por la clustering key, así que no hace falta `ALLOW FILTERING` ni índices secundarios (ADR-016).
- *¿Y si una org tiene años de historia?* La partición `org_id` de `org_daily_usage_by_service` crecería sin límite. La solución es agregar un bucket mensual a la partition key (backlog D4). Con el volumen actual, cada partición tiene menos de 1.000 filas.

**Analítica**

- *¿Por qué MAD y no z-score?* La media y el desvío se inflan con los mismos outliers que se buscan. En la evaluación, el z-score casi no detecta nada. Ver `docs/analitica_ml.md`.
- *¿Por qué el recall es bajo?* Cada serie tiene ~3 eventos por día y un coeficiente de variación de ~0,64. Un pico ×3 queda dentro del ruido normal. El umbral se eligió con un criterio operativo: máximo recall con un presupuesto de ≤ 0,5 % de días marcados (~1 alerta por día para toda la plataforma), para evitar fatiga de alertas. El recall crece con el tamaño del pico: 10 % para ×3-×5 y 49 % para ×7-×10.
- *¿Cómo se evaluó sin etiquetas?* Con inyección controlada de picos sobre una copia de las series reales. Se informan dos precisiones: una que excluye los días que ya estaban marcados en los datos reales y otra conservadora, que los cuenta como falsos positivos (ADR-011).

**Proceso**

- *¿Qué se corrigió respecto de E1?* Ver `docs/plan_de_correcciones.md`: el watermark, el grano del detector, `mergeSchema`, los precios y la región de AstraDB, entre otras cosas.
- *¿Qué harían con dos semanas más?* Validar AstraDB (D1), compactar Bronze (D3), un detector online en el speed layer (D5) y CI (D9).
