# DECISIONS.md: registro de decisiones (ADR)

Registro de decisiones técnicas, alternativas y justificaciones de **Cloud Provider Analytics**.
Formato por ADR: **Estado · Origen · Contexto · Decisión · Alternativas · Consecuencias / trade-offs**.

- **Origen E1**: decidido en la primera entrega ([`docs/entregas/entrega1_diseno_y_fundacion.pdf`](docs/entregas/entrega1_diseno_y_fundacion.pdf)); se ratifica o se corrige.
- **Origen E2/E3**: decisión nueva, tomada al implementar.
- Las correcciones respecto de E1 están consolidadas en [`docs/plan_de_correcciones.md`](docs/plan_de_correcciones.md).

| ADR | Título | Estado | Origen |
|---|---|---|---|
| [001](#adr-001--patrón-lambda) | Patrón Lambda | Aceptada (ratificada) | E1 |
| [002](#adr-002--dataset-oficial-versionado-e-inmutable) | Dataset oficial versionado e inmutable | Aceptada | E2 |
| [003](#adr-003--entorno-de-ejecución-validado-docker-local-colab--astradb-soportado) | Entorno de ejecución: Docker local validado, Colab + AstraDB soportado | Aceptada (modifica E1) | E1→E2 |
| [004](#adr-004--stack-y-versiones) | Stack y versiones | Aceptada | E2 |
| [005](#adr-005--zonas-naming-y-reglas-de-promoción-del-data-lake) | Zonas, naming y promoción del Data Lake | Aceptada (ratificada) | E1 |
| [006](#adr-006--particionamiento-retención-y-control-de-archivos) | Particionamiento, retención y control de archivos | Aceptada (precisa E1) | E1→E2 |
| [007](#adr-007--esquemas-explícitos-y-cast-con-fallback-controlado) | Esquemas explícitos y cast con fallback controlado | Aceptada | E2 |
| [008](#adr-008--streaming-watermark-deduplicación-trigger-y-checkpoint) | Streaming: watermark, dedupe, trigger y checkpoint | Aceptada (corrige E1) | E1→E2 |
| [009](#adr-009--late-data-más-allá-del-watermark-reconciliación-batch) | Late data más allá del watermark: reconciliación batch | Aceptada | E2 |
| [010](#adr-010--reglas-de-calidad-bloqueo-vs-flag-y-umbral-de-costo) | Reglas de calidad: bloqueo vs flag y umbral de costo | Aceptada (corrige E1) | E1→E2 |
| [011](#adr-011--detección-de-anomalías-de-costo) | Detección de anomalías de costo | Aceptada (corrige E1) | E1→E3 |
| [012](#adr-012--broadcast-joins-de-dimensiones) | Broadcast joins de dimensiones | Aceptada (ratifica E1) | E1 |
| [013](#adr-013--scd-tipo-2-para-organizaciones) | SCD tipo 2 para organizaciones | Aceptada | E2 |
| [014](#adr-014--compatibilidad-de-esquema-v1v2-y-features) | Compatibilidad de esquema v1/v2 y features | Aceptada (corrige E1) | E1→E2 |
| [015](#adr-015--carga-a-cassandra-con-el-driver-de-python) | Carga a Cassandra con el driver de Python | Aceptada | E2 |
| [016](#adr-016--modelo-de-serving-query-first) | Modelo de serving query-first | Aceptada (corrige E1) | E1→E3 |
| [017](#adr-017--pii-y-secretos) | PII y secretos | Aceptada | E2 |
| [018](#adr-018--normalización-de-revenue-a-usd) | Normalización de revenue a USD | Aceptada | E3 |
| [019](#adr-019--sla-breach-desde-la-fuente-recálculo-solo-como-fallback) | SLA breach desde la fuente, recálculo como fallback | Aceptada | E3 |
| [020](#adr-020--ventanas-relativas-a-la-última-fecha-con-datos) | Ventanas relativas a la última fecha con datos | Aceptada | E3 |
| [021](#adr-021--metadatos-y-linaje-propios) | Metadatos y linaje propios | Aceptada | E2 |
| [022](#adr-022--responsabilidades-por-dominio-y-componente) | Responsabilidades por dominio y componente | Aceptada (corrige E1) | E1→E3 |

---

## ADR-001 · Patrón Lambda

- **Estado**: Aceptada (ratificada) · **Origen**: E1
- **Contexto**: la consigna exige streaming de eventos y batch de maestros/facturación. Los maestros (CRM, facturación, tickets, NPS, marketing) cambian a lo sumo diariamente; los eventos de uso necesitan latencia baja para métricas operativas.
- **Decisión**: Lambda.
  - *Speed layer*: Structured Streaming sobre `usage_events_stream/*.jsonl` → Bronze y una vista horaria near real-time (`org_service_usage_hourly`) que se sirve en Cassandra.
  - *Batch layer*: CSV de maestros → Bronze; Silver y Gold se recalculan en batch desde Bronze. El batch layer también **corrige** al speed layer: recupera los eventos que llegaron después del watermark (ADR-009).
  - Ambos caminos convergen en Gold (mismos marts) y en el mismo keyspace.
- **Alternativas**: *Kappa* (todo como stream con re-stream/backfill): obliga a modelar CSV estáticos como streams y a mantener estado para joins con dimensiones que no cambian; más complejidad sin beneficio para fuentes diarias. *Solo batch*: no cumple el requisito de streaming.
- **Consecuencias**: hay dos caminos de código para los eventos. Se mitiga reutilizando la misma función `parse_events` en stream y en reconciliación, y la misma lógica Gold para todos.

## ADR-002 · Dataset oficial versionado e inmutable

- **Estado**: Aceptada · **Origen**: E2
- **Contexto**: la consigna pide "datos de muestra y mecanismo reproducible para obtenerlos" (§1.3), que Landing sea inmutable (§3.2) y un dataset reducido para la demo remota (§8.4). El dataset de la cátedra (`cloud_provider_challenge_dataset_v1.zip`, 2 MB) tiene 7 CSV y 120 fragmentos JSONL con 43 200 eventos de 60 días (2025-07-03 → 2025-08-31).
- **Decisión**:
  - El zip se versiona en `data/source/` (es chico y es la fuente de verdad).
  - `make data` (`cli extract`) lo descomprime en `data/landing/` solo si Landing está vacío.
  - `data/source/landing_manifest.json` guarda el SHA-256 de cada archivo de Landing; todo `run-all` empieza con `verify-landing` y **aborta si algún archivo cambió, falta o sobra**. Es la garantía verificable de inmutabilidad.
  - El pipeline jamás escribe en Landing. `make reset` puede borrar la copia extraída porque se regenera idéntica desde el zip.
- **Alternativas**:
  - Datos sintéticos propios: se implementó un generador mientras el dataset no estaba disponible; se descartó al recibir el oficial, para no mantener dos fuentes con esquemas distintos.
  - Descargar el zip en cada corrida: agrega una dependencia de red en la demo.
- **Consecuencias**: el dataset no trae etiquetas de anomalías, así que el detector se evalúa por inyección controlada (ADR-011).

## ADR-003 · Entorno de ejecución: Docker local validado, Colab + AstraDB soportado

- **Estado**: Aceptada (modifica E1) · **Origen**: E1→E2
- **Contexto**: E1 eligió Google Colab + AstraDB free tier. La consigna admite "Google Colab o un entorno equivalente validado" (§2.2) y exige reproducir desde un entorno limpio, demo remota y un plan alternativo si falla AstraDB o la conectividad (§8.4).
- **Decisión**:
  - **Entorno validado**: Docker Compose con dos servicios. `pipeline` corre Python 3.11, Java 17 y PySpark 3.5 en modo local; `cassandra` es Cassandra 4.1. Un `make pipeline` ejecuta todo end-to-end en pocos minutos, sin cuentas ni credenciales.
  - **AstraDB / Colab**: soportados por configuración (`SERVING_BACKEND=astra`, Secure Connect Bundle y token por variables de entorno; notebook `notebooks/colab_quickstart.ipynb`). El mismo código y el mismo CQL; en Astra se omite el `CREATE KEYSPACE` (se crea desde la consola).
- **Alternativas**: solo Colab, que depende de la sesión (12 h, RAM variable) y de una cuenta Astra para evaluar; solo Astra, sin plan B ante fallas de red.
- **Consecuencias**: la evidencia incluida se generó contra Cassandra local. El camino AstraDB está implementado pero **no fue validado en esta entrega** por falta de credenciales: queda como ítem del backlog ([`docs/backlog.md`](docs/backlog.md)). Cassandra local también es el plan B de la demo.

## ADR-004 · Stack y versiones

- **Estado**: Aceptada · **Origen**: E2
- **Decisión**: PySpark 3.5.3 (`dropDuplicatesWithinWatermark`, `_metadata` en file sources), Python 3.11, OpenJDK 17, Cassandra 4.1, `cassandra-driver` 3.29.2, PyYAML 6.0.2, pytest 8.3.3. Versiones fijadas en `requirements.txt` e imagen base fijada en `infra/Dockerfile`.
- **Trade-off**: Python 3.11 y no 3.12+ porque `cassandra-driver` 3.29 usa `asyncore`, que se eliminó en 3.12.

## ADR-005 · Zonas, naming y reglas de promoción del Data Lake

- **Estado**: Aceptada (ratificada) · **Origen**: E1
- **Decisión**:
  - Rutas: `data/landing/` (inmutable, el pipeline solo lee), `data/lake/{bronze,silver,gold,quarantine}/<tabla>/`, `data/_checkpoints/<query>/` y `data/_meta/` (manifiestos, linaje, DQ, catálogo).
  - Nombres en `snake_case`. Bronze usa el nombre de la fuente; Silver usa `dim_*` para dimensiones y el nombre del hecho; Gold respeta los nombres de referencia de la consigna (§7.3).
  - **Promoción**:
    - Landing→Bronze: tipado explícito, columnas técnicas (`ingest_ts`, `source_file`, `ingest_date`/`event_date`, `run_id`), dedupe exacto.
    - Bronze→Silver: solo registros que pasan las reglas bloqueantes; el resto va a `quarantine/<tabla>` con `dq_failed_rules`.
    - Silver→Gold: agregados con grano declarado y clave única verificada por `idempotency-check`.
    - Gold→Serving: upsert por PK.
- **Consecuencias**: la ruta base es configurable (`paths.lake`), así que en Colab puede apuntar a Google Drive sin tocar código.

## ADR-006 · Particionamiento, retención y control de archivos

- **Estado**: Aceptada (precisa E1: "Parquet particionado por date, service") · **Origen**: E1→E2
- **Decisión**:

| Dataset | Partición | Justificación |
|---|---|---|
| Bronze maestros | `ingest_date` | Un snapshot por día de carga; re-ejecutar el mismo día reemplaza solo esa partición (overwrite dinámico) |
| Bronze `usage_events` | `event_date` | Las consultas y el reproceso son por fecha de evento |
| Silver `usage_events` | `event_date` | ~1.4 k filas/día, un archivo por día; habilita pruning por rango de fechas |
| Silver dimensiones/maestros | sin partición | < 3 k filas; particionar generaría archivos de pocos KB |
| Gold diarios (`org_daily_usage_by_service`, `cost_anomaly_mart`, `top_services_by_org_14d`) | mes (`usage_month` / `as_of_month`) | ~300 filas/día; particionar por día produciría 90 archivos chicos |
| Gold chicos (revenue, tickets, genai) | sin partición | Decenas a pocos miles de filas |

  - **Control de archivos**: `repartition(<columnas de partición>)` antes de escribir, así queda un archivo por partición; `coalesce(1)` en tablas chicas y en la quarantine del stream.
  - Se decide **no** particionar por `service`: con 6 servicios multiplicaría por 6 los archivos sin un patrón de consulta que lo aproveche (en Serving, la consulta por servicio la resuelve Cassandra).
  - **Retención** (política documentada y configurable; la demo cubre 90 días):
    - Landing: 30 días tras la ingesta.
    - Bronze: 180 días (permite reprocesar).
    - Silver: 13 meses.
    - Gold: 90 días de granularidad diaria y 24 meses de granularidad mensual.
    - Quarantine: 90 días.
    - Checkpoints: mientras exista la query.
- **Trade-off**: el file sink del stream escribe un archivo por partición y micro-batch (~200 archivos en Bronze para 90 días). Se acepta en Bronze porque Silver compacta a uno por día. Una compactación periódica de Bronze queda en el backlog (deseable).

## ADR-007 · Esquemas explícitos y cast con fallback controlado

- **Estado**: Aceptada · **Origen**: E2
- **Contexto**: hay campos numéricos que llegan como texto, valores como "N/A", formatos de fecha mixtos y booleanos como `yes`/`1`/`True`.
- **Decisión**: Landing se lee con esquemas explícitos de tipo string (`schemas.py`), lo que nunca descarta registros. Bronze aplica tipos explícitos con funciones `safe_*`: devuelven `NULL` si no pueden castear, quitan separadores de miles y prueban varios formatos de timestamp. La columna `_cast_errors` lista los campos cuyo valor no nulo no pudo convertirse. Los tokens nulos (`""`, `N/A`, `null`, `-`) se tratan como faltantes, no como errores.
- **Alternativas**: `inferSchema` (no determinista y frágil); modo `FAILFAST` (frena todo el pipeline por un registro); `PERMISSIVE` con `_corrupt_record` (pierde el detalle de qué campo falló).
- **Consecuencias**: la regla `value_parseable` de Silver se basa en `_cast_errors` y nada se pierde en silencio. `spark.sql.ansi.enabled=false` es necesario para que los cast inválidos devuelvan `NULL`.

## ADR-008 · Streaming: watermark, deduplicación, trigger y checkpoint

- **Estado**: Aceptada (**corrige** el supuesto 2 de E1: "desorden < 1 h, watermark de 1 h") · **Origen**: E1→E2
- **Contexto (medido, `evidence/profiling/landing_profile.md`)**: los 120 fragmentos **no** siguen el orden del tiempo de evento. El primero ya contiene eventos del 2025-07-03 al 2025-08-31. Medido en el orden en que Spark lee los archivos, el retraso de cada evento respecto del máximo ya visto es p50 = 713 h, p99 = 1 424 h y máximo = 1 440 h (60 días). El 99 % de los eventos llega con más de 1 h de retraso.
- **Decisión**:
  - Esquema explícito; `withWatermark("event_ts", "61 days")`, es decir, el retraso máximo observado más un día de margen; `dropDuplicatesWithinWatermark(["event_id"])`.
  - File sink Parquet particionado por `event_date` con checkpoint (exactly-once a nivel archivo vía `_spark_metadata`).
  - `maxFilesPerTrigger=4` (30 micro-batches); `trigger(availableNow=True)` para la demo. El mismo código corre continuo con `processingTime`.
  - Los registros sin `event_id` o con timestamp no parseable van por otra query a `quarantine/usage_events_stream`.
  - El watermark es configurable (`CPA__STREAMING__WATERMARK`).
- **Alternativas**:
  - 1 h (E1): con este dataset se descartarían ~99 % de los eventos en el speed layer. Se recuperarían en batch (ADR-009), pero el speed layer dejaría de cumplir su función.
  - Reordenar los archivos: viola la inmutabilidad de Landing y no representa el escenario simulado (re-entrega desordenada).
- **Trade-off**: con 61 días, el estado de dedupe y de ventanas retiene todo el histórico de la demo (43 k claves, pocos MB). En producción, con llegada ordenada, el valor volvería a horas y el estado quedaría acotado. Por eso se parametriza y no se fija en código. Los descartes se miden (`numRowsDroppedByWatermark`, en `evidence/streaming/`). Re-ejecutar con el mismo checkpoint procesa 0 filas (`evidence/idempotency.md`).

## ADR-009 · Late data más allá del watermark: reconciliación batch

- **Estado**: Aceptada · **Origen**: E2
- **Contexto**: el speed layer descarta los eventos con `event_ts` anterior al watermark. Para FinOps no es aceptable perder costo, y el watermark es un parámetro operativo que puede ajustarse a la baja en producción (ADR-008).
- **Decisión**: el job `reconcile` lee todo Landing en batch y escribe en `bronze/usage_events_backfill` los `event_id` válidos que no están en el Bronze del stream, recalculando el resultado completo en cada ejecución (idempotente). Silver une ambos datasets y aplica un **dedupe global** por `event_id`: el stream solo deduplica dentro del horizonte del watermark.
- **Por qué otro dataset**: el lector del Bronze del stream solo ve los archivos listados en su log `_spark_metadata`; escribir en batch en ese mismo directorio dejaría datos invisibles.
- **Consecuencias**: Silver queda completo aunque el speed layer haya descartado eventos. `is_late_recovered` / `late_recovered_events` dejan trazabilidad hasta Gold. Con el watermark de 61 días la reconciliación recupera 0 eventos sobre este dataset (está medido); con `CPA__STREAMING__WATERMARK="1 hour"` recupera los descartados.

## ADR-010 · Reglas de calidad: bloqueo vs flag y umbral de costo

- **Estado**: Aceptada (corrige E1, que validaba `cost_increment > 0` y `nps > 0`) · **Origen**: E1→E2
- **Decisión**: las reglas son declarativas (`transforms/quality.py`) y tienen dos acciones:
  - **quarantine (bloqueante)**: el registro va a `quarantine/<tabla>` con `dq_failed_rules` y `dq_checked_at`.
  - **flag**: el registro sigue en Silver con la columna `dq_<regla>`.
  - Reglas mínimas de la consigna: `event_id` no nulo y único (único por dedupe global); `cost_usd_increment >= -0.01`; `unit` no nulo cuando existe `value`.
  - Un costo menor a -0.01 se trata como **anomalía de costo negativo**: va a quarantine con el motivo `cost_min_threshold`. Los valores en [-0.01, 0) se toleran como ajustes de redondeo y se marcan con el flag `small_negative_cost`.
  - NPS: tanto en `customers_orgs` como en `nps_surveys` el dataset trae un **índice NPS** (−28, 81, 15...), no una nota de 0 a 10. El rango válido es [−100, 100]; se corrige el `nps > 0` de E1, que descartaba NPS negativos legítimos. Una encuesta sin puntaje va a quarantine; en el maestro de organizaciones, un valor fuera de rango se anula y se marca con un flag.
- **Consecuencias**: `evidence/data_quality/dq_report.md` publica las fallas por regla y `quarantine_samples/*.csv` muestras auditables. Cada ejecución reemplaza la quarantine.

## ADR-011 · Detección de anomalías de costo

- **Estado**: Aceptada (corrige E1: "z-score en ventana de 1 hora" en Silver) · **Origen**: E1→E3
- **Contexto**: la consigna pide flags o scores con métodos justificados (z-score, MAD o percentiles) y un componente analítico/ML con métricas y limitaciones. El dataset tiene outliers reales (costo máximo por evento 317 USD vs p99 16,5) pero **no trae etiquetas**.
- **Decisión**: detector sobre costo **diario** por (org, servicio), en Gold (`cost_anomaly_mart`):
  1. Línea base = mediana de las 14 observaciones previas (excluye el día evaluado, así un spike no se esconde a sí mismo).
  2. `log_ratio = ln((costo + ε) / (base + ε))`: elimina cambios de nivel (recursos nuevos, tendencia) y hace comparables series de distinto tamaño.
  3. Robust z (MAD) del `log_ratio` de cada serie; anomalía si `robust_z > 3,0` y hay al menos 7 observaciones previas. Solo se marcan aumentos de costo.
  - También se calculan z-score (> 3) y percentil 99, para comparar.
- **Evaluación por inyección controlada** (`jobs/analytics.py`, `evidence/analytics/anomaly_evaluation.json`):
  - Se multiplican por ×3-×10 200 celdas (org, servicio, día) elegidas por hash determinístico, sobre una **copia en memoria** de las series reales, y se mide qué método las recupera.
  - Se informan dos precisiones. La primera excluye de los falsos positivos los días que ya estaban marcados en los datos sin modificar (son anomalías reales o, al menos, no los causó la inyección). La *conservadora* los cuenta como falsos positivos.
  - Se hace un barrido del umbral MAD entre 2,5 y 7, y para cada valor se mide también cuántos días reales se marcarían (`real_alert_rate`).
- **Elección del umbral (corrige el 3,5 de Iglewicz & Hoaglin)**: con la exclusión anterior la precisión queda en ~1,0 para todos los umbrales, así que no sirve para elegir. El criterio es operativo: **máximo recall con un presupuesto de alertas reales ≤ 0,5 % de los días-serie** (`anomaly.alert_budget`), que equivale a ~1 alerta por día para toda la plataforma. El job calcula el umbral recomendado y avisa en el log si difiere del configurado. Con el dataset oficial recomienda 3,0: recall 0,30, 43 días reales marcados (0,39 %). Con 2,5 se marcarían 64 días (0,58 %), fuera del presupuesto. El detalle está en [`docs/analitica_ml.md`](docs/analitica_ml.md).
- **Por qué MAD**: la media y el desvío del z-score se inflan con los propios outliers y suponen normalidad; MAD es robusto con hasta 50 % de contaminación. En la evaluación, el z-score recupera 2 de 200 picos. El percentil 99 tiene más recall (0,375), pero marca por construcción el máximo de cada serie: 151 días reales (1,4 %), casi 3 veces el presupuesto. El método es configurable (`anomaly.method`).
- **Por qué diario y no horario (corrección de E1)**: cada serie (org, servicio) tiene ~3 eventos por día. A nivel horario la mayoría de las celdas tiene 0-1 eventos y la varianza haría que dominaran los falsos positivos. Además, el consumidor de FinOps trabaja con costo diario.
- **Limitaciones**:
  - Las series son ruidosas: el coeficiente de variación mediano es 0,64. Los picos ×3-×5 quedan dentro del ruido normal (recall 0,10); los ×7-×10 se detectan en el 49 % de los casos.
  - Es una vista batch recalculada (Lambda batch layer), no un detector online (backlog D5).
  - No se evalúan las primeras 7 observaciones de cada serie.
  - La evaluación usa picos sintéticos multiplicativos sobre datos reales: no mide la detección de patrones graduales (drift).

## ADR-012 · Broadcast joins de dimensiones

- **Estado**: Aceptada (ratifica la mitigación del riesgo 5 de E1) · **Origen**: E1
- **Decisión**: `F.broadcast()` explícito para `dim_orgs` y `dim_resources` (menos de 1 MB cada una) y para las etiquetas de la evaluación de anomalías. Las tasas FX vienen en cada factura (`exchange_rate_to_usd`, ADR-018), así que no hay tabla FX que cruzar. Los hechos nunca se cruzan entre sí sin agregar antes.

## ADR-013 · SCD tipo 2 para organizaciones

- **Estado**: Aceptada · **Origen**: E2
- **Decisión**: `silver/dim_orgs` es SCD2:
  - Atributos rastreados: nombre, industria, región, plan, enterprise, lifecycle y fuente de marketing.
  - Columnas: `valid_from`, `valid_to` (9999-12-31 si está abierta), `is_current` y `row_hash`.
  - Fecha efectiva = `ingest_date` del snapshot.
  - Una clave ausente en un snapshot **no** cierra la versión: se interpreta como "no re-enviada", no como baja.
  - El resto de los maestros (usuarios, recursos, tickets, facturación) se toman del último snapshot (SCD1), porque sus cambios no son analíticos para los marts pedidos.
  - El dataset trae un único snapshot, así que todas las versiones quedan abiertas. El mecanismo está probado con cambios simulados en `tests/test_scd.py`.
- **Consecuencias**: el merge es idempotente gracias al hash (tests en `tests/test_scd.py`). Se escribe con staging + swap porque lee su propia salida.

## ADR-014 · Compatibilidad de esquema v1/v2 y features

- **Estado**: Aceptada (corrige E1: `mergeSchema=true`) · **Origen**: E1→E2
- **Decisión**:
  - Un único esquema explícito superconjunto v1+v2: en v1 faltan las claves `carbon_kg`/`genai_tokens` y quedan `NULL`. `mergeSchema` no aplica porque la fuente es JSON con esquema explícito; sí aplicaría a Parquets con esquemas distintos, que acá no existen.
  - `NULL` significa "no medido" y **nunca** se reemplaza por 0. `genai_tokens_by_org_date` expone `tokens_measured` y calcula `cost_per_1k_tokens_usd` solo cuando hay tokens.
  - `schema_version` se infiere si falta.
  - Features: `daily_cost_usd`, `requests`, `cpu_hours`, `storage_gb_hours`, `genai_tokens`, `carbon_kg` (6, la consigna pide 3), más `events`, `late_recovered_events` y `schema_v2_share`.
  - En el dataset, v2 empieza el 2025-07-18: 10 800 eventos v1 y 32 400 v2. `genai_tokens` solo existe para el servicio `genai` en v2.

## ADR-015 · Carga a Cassandra con el driver de Python

- **Estado**: Aceptada · **Origen**: E2
- **Decisión**:
  - `cassandra-driver` con `INSERT` preparados (en Cassandra, INSERT = upsert por PK) ejecutados con `execute_concurrent_with_args` desde cada partición Spark (`mapPartitions`).
  - Para el speed layer, desde `foreachBatch`.
  - El mismo código sirve para Cassandra local y para AstraDB (Secure Connect Bundle).
- **Alternativas**: Spark Cassandra Connector. Requiere descargar jars de Maven en cada sesión, no es el mismo artefacto para todos los backends y no aporta ventaja de rendimiento para ~90 k filas. Se deja en el backlog para volúmenes mayores.
- **Consecuencias**: re-cargar no duplica (lo verifica `idempotency-check`: conteos antes/después). `serving_load` falla si las filas en Cassandra no coinciden con Gold.

## ADR-016 · Modelo de serving query-first

- **Estado**: Aceptada (corrige las PK del diagrama de E1) · **Origen**: E1→E3
- **Decisión**: una tabla por patrón de consulta. El detalle y el CQL están en [`docs/serving_model.md`](docs/serving_model.md); el esquema, en `cql/schema.cql`.
  - **Q1** `org_daily_usage_by_service`: PK `((org_id), usage_date, service)`, orden `usage_date DESC`; el rango de fechas es un slice de clustering dentro de una partición.
  - **Q2** `top_services_by_org_14d`: PK `((org_id, as_of_date), rank)`. *Cambio vs E1*: Cassandra no ordena por agregados, así que el ranking de 14 días se precalcula en Gold para cada fecha y la consulta es un `LIMIT N` sobre la clustering key.
  - **Q3** `tickets_by_severity_date`: PK `((severity), date)`, vista de plataforma. Además, `tickets_by_org_date` con PK `((org_id), severity, date)`. *Cambio vs E1*: el orden de clustering pasa de `(date, severity)` a `(severity, date)` para poder fijar la severidad y filtrar por rango de fechas sin `ALLOW FILTERING`; el grano no cambia.
  - **Q4** `revenue_by_org_month`: PK `((org_id), month)`; y `revenue_by_month`: PK `((scope), month)`, total de plataforma.
  - **Q5** `genai_tokens_by_org_date`: PK `((org_id), date)`.
  - Extras:
    - `cost_anomaly_mart` (por org) y `cost_anomalies_by_month` (solo flags, por mes).
    - `org_service_usage_hourly` (speed layer), con PK `((org_id, usage_date), window_start, service)` para acotar el tamaño de partición a un día.
- **Consecuencias**:
  - Hay duplicación deliberada entre tablas (patrón normal en Cassandra).
  - Las particiones están acotadas: la más grande, `org_daily_usage_by_service` por org, crece ~6 filas por día. Para años de historia se agregaría un bucket mensual a la partition key (backlog).
  - Se usa `SimpleStrategy` con RF=1 en local; en Astra la replicación la gestiona el servicio.

## ADR-017 · PII y secretos

- **Estado**: Aceptada · **Origen**: E2
- **Decisión**:
  - `users.email` es el único dato personal: se **seudonimiza** en Silver (`email_sha256` = SHA-256 de salt + email) y se conserva solo el dominio. El email en claro existe únicamente en Landing/Bronze, con acceso restringido al rol de ingesta.
  - Credenciales (Cassandra/Astra) y salt solo por variables de entorno o `config/.env`, que está en `.gitignore`; el repo incluye `config/.env.example` sin valores.
  - Ningún dato del pipeline va a URLs ni logs.
- **Consecuencias**: Gold y Cassandra no contienen PII. Detalle en [`docs/gobierno.md`](docs/gobierno.md).

## ADR-018 · Normalización de revenue a USD

- **Estado**: Aceptada · **Origen**: E3
- **Contexto (medido)**: hay 160 facturas en USD, 51 en ARS y 29 en EUR, todas con `exchange_rate_to_usd`. Las facturas en USD traen tasas entre 0,97 y 1,03. Los subtotales tienen la misma magnitud (~500-1 100) en las tres monedas.
- **Decisión**:
  - USD→USD = 1,0 por definición; la tasa de la fuente se ignora y se marca con el flag `usd_rate_is_one`.
  - Para ARS y EUR se aplica la tasa de la factura. Si faltara, se usa el promedio de la misma moneda y mes (`fx_source`).
  - Los créditos vacíos son 0 y siempre restan (`abs`).
  - Los impuestos nulos se imputan en 0 con el flag `taxes_imputed`.
  - **Signo del subtotal**: 13 facturas traen `subtotal` negativo con `taxes` positivo e igual al 21 % de |subtotal|. Es un error de signo, no una nota de crédito, así que se corrige a `abs(subtotal)` con el flag `subtotal_sign_ok` en lugar de mandarlas a quarantine (se perdería el revenue de esos org-mes). Un subtotal negativo sin esa evidencia sigue bloqueado por `subtotal_non_negative`.
  - `revenue_usd = subtotal_usd − credits_usd + taxes_usd`.
  - El mart agrega `usage_cost_usd` del mes para contrastar lo facturado contra el consumo medido.
- **Observación para negocio**: aplicar la tasa literalmente deja las facturas ARS en ~1 USD, porque el subtotal parece estar ya en una magnitud de USD. Se respeta el contrato del dato (`subtotal` en moneda local × tasa) y se exponen `subtotal_local`, `currency` y `fx_rate_to_usd` en Gold y Cassandra para que el desvío sea auditable. La validación con el dueño de facturación queda en el backlog.

## ADR-019 · SLA breach desde la fuente, recálculo solo como fallback

- **Estado**: Aceptada · **Origen**: E3
- **Contexto (medido)**: `created_at`/`resolved_at` vienen solo con fecha (sin hora), así que un SLA de 4 h para `critical` no se puede recalcular con precisión. `sla_breached` está completo en la fuente (95 de 1 000 en `True`).
- **Decisión**: se usa el flag de la fuente. Solo si faltara, se recalcula con la política `sla_hours` (critical 4 h, high 8 h, medium 24 h, low 72 h); `sla_source` indica el origen. La resolución se expresa en días (`resolution_days`).

## ADR-020 · Ventanas relativas a la última fecha con datos

- **Estado**: Aceptada · **Origen**: E3
- **Decisión**: "últimos 14/30 días" se calcula respecto de `as_of_date`: por defecto la última `usage_date` en Gold (2025-08-31 en el dataset oficial), configurable en `queries.as_of_date`. Con datos históricos fijos, "hoy" no tiene sentido y haría que las consultas no fueran reproducibles.

## ADR-021 · Metadatos y linaje propios

- **Estado**: Aceptada · **Origen**: E2
- **Decisión**:
  - Cada job corre dentro de `RunContext`, que escribe un manifiesto JSON por ejecución en `data/_meta/runs/` con inputs, outputs (filas, archivos, bytes, particiones), métricas, duración y estado.
  - También agrega aristas origen→destino a `data/_meta/lineage.jsonl`.
  - `report` reconstruye desde esos hechos el catálogo (`catalog.json`: esquema, clasificación, owner y particiones por dataset) y el grafo de linaje (`evidence/lineage.md`).
- **Alternativas**: OpenLineage/Marquez, Apache Atlas o DataHub. Implican infraestructura adicional desproporcionada para el alcance; quedan como fuera de alcance en el backlog.

## ADR-022 · Responsabilidades por dominio y componente

- **Estado**: Aceptada (corrige E1) · **Origen**: E1→E3
- **Contexto**: la división de tareas por integrante de E1 ya no aplica: el proyecto lo continúa un único integrante, Juan Ignacio Fernández Dinardo (legajo 62466).
- **Decisión**: Juan Ignacio Fernández Dinardo es responsable de todos los componentes técnicos: infraestructura, camino batch, streaming, serving, analítica, gobierno y documentación. Se mantiene la propiedad de los datos por dominio de negocio: FinOps, Soporte y Producto son owners (aprueban) de sus marts Gold y de sus reglas de calidad. La matriz RACI está en [`docs/gobierno.md`](docs/gobierno.md).
- **Consecuencias**: la estimación de esfuerzo de E1 queda como referencia histórica. El alcance obligatorio no cambia; lo deseable sigue priorizado en [`docs/backlog.md`](docs/backlog.md).
