# Cloud Provider Analytics

Proyecto integrador de Big Data (ITBA, 2C 2026). Es un pipeline **Lambda** sobre un **data lake Parquet por capas** (Landing → Bronze → Silver → Gold). Consume los datos de un proveedor cloud ficticio: maestros en CSV y eventos de uso en JSONL simulados como streaming. Los resultados se sirven desde **Cassandra/AstraDB** para FinOps, Soporte y Producto/GenAI.

- **Batch**: 7 maestros CSV → Bronze (tipado, columnas técnicas, dedupe) → Silver (normalización, reglas de calidad, quarantine, SCD2) → Gold (8 marts).
- **Streaming**: eventos JSONL con Spark Structured Streaming (esquema explícito, watermark, dedupe por `event_id`, checkpoint). El *speed layer* hace upsert horario a Cassandra; el *batch layer* reconcilia y recalcula.
- **Serving**: 10 tablas query-first. Las 5 consultas obligatorias tienen su CQL, su justificación y sus resultados en `evidence/queries/`.
- **Analítica**: detector de anomalías de costo diario (MAD robusto sobre log-ratio contra una mediana móvil), evaluado por inyección controlada.
- **Gobierno**: reglas DQ declarativas, quarantine con motivo, manifiestos de ejecución, linaje, catálogo con clasificación PII, logs JSON y pseudonimización de emails.

| Documento | Contenido |
|---|---|
| [`docs/arquitectura.md`](docs/arquitectura.md) | Arquitectura final, diagrama, requisitos, 5V, recursos y riesgos |
| [`DECISIONS.md`](DECISIONS.md) | ADRs: decisiones, alternativas y justificación (incluye las de E1) |
| [`docs/diccionario_de_datos.md`](docs/diccionario_de_datos.md) | Diccionario de Landing, Bronze, Silver, Gold y Cassandra |
| [`docs/serving_model.md`](docs/serving_model.md) | Modelo de serving, CQL, justificación query-first y resultados |
| [`docs/gobierno.md`](docs/gobierno.md) | Calidad, metadatos, linaje, seguridad y observabilidad |
| [`docs/analitica_ml.md`](docs/analitica_ml.md) | Detector de anomalías: método, evaluación y limitaciones |
| [`docs/plan_de_correcciones.md`](docs/plan_de_correcciones.md) | Correcciones incorporadas sobre la entrega 1 |
| [`docs/backlog.md`](docs/backlog.md) | Backlog priorizado (obligatorio / deseable / fuera de alcance) |
| [`docs/presentacion/presentacion_ejecutiva.md`](docs/presentacion/presentacion_ejecutiva.md) | Presentación ejecutiva (Marp) |
| [`docs/video_guion.md`](docs/video_guion.md) · [`docs/defensa.md`](docs/defensa.md) | Guion del video, demo, plan B y preguntas esperables |
| [`evidence/`](evidence/) | Evidencias regenerables de la última corrida limpia |

## Quickstart

### 1. Requisitos

| Herramienta | Versión probada | Notas |
|---|---|---|
| Docker Engine / Docker Desktop | 29.8 con Compose v5.5 (sirve cualquier Compose v2+) | Única dependencia obligatoria. Asignar ≥ 4 GB de RAM a Docker |
| GNU Make | 3.81+ | Opcional: cada target es un comando `docker compose` que se puede copiar del `Makefile` |
| Disco libre | ~3 GB | Imágenes (~1,5 GB) más el lake (< 100 MB) |

La imagen del pipeline fija Python 3.11, OpenJDK 17, PySpark 3.5.3, cassandra-driver 3.29.2, PyYAML 6.0.2 y pytest 8.3.3 (`requirements.txt`, `infra/Dockerfile`). Cassandra corre como `cassandra:4.1`. No hace falta Python, Java ni Spark en el host.

### 2. Instalación

```bash
git clone <url-del-repo> cloud-provider-analytics && cd cloud-provider-analytics
make build          # construye la imagen cpa-pipeline:local
make up             # levanta Cassandra 4.1 y espera a que esté healthy (~60 s la primera vez)
```

### 3. Configuración

- Toda la configuración no secreta está en [`config/pipeline.yaml`](config/pipeline.yaml): rutas, Spark, watermark, umbrales de calidad, SLA, anomalías, serving y parámetros de las consultas.
- Cualquier clave se puede sobrescribir con una variable `CPA__SECCION__CLAVE`, por ejemplo `CPA__ANOMALY__MAD_THRESHOLD=3.5`.
- Los secretos van en `config/.env`, que está en `.gitignore`. Se crea desde el ejemplo:

```bash
cp config/.env.example config/.env   # opcional en local: sin él se usa la Cassandra de Docker y una sal PII de desarrollo
```

Para usar **AstraDB** en lugar de Cassandra local, completar en `config/.env`: `SERVING_BACKEND=astra`, `ASTRA_SECURE_BUNDLE_PATH` y `ASTRA_TOKEN`. La alternativa sin Docker es [`notebooks/colab_astradb_quickstart.ipynb`](notebooks/colab_astradb_quickstart.ipynb). Ver ADR-003.

### 4. Datos

El dataset oficial está versionado en `data/source/cloud_provider_challenge_dataset_v1.zip` (2 MB), junto con su manifiesto SHA-256 (`data/source/landing_manifest.json`).

```bash
make data           # descomprime a data/landing/ y verifica cada archivo contra el manifiesto
```

Si un archivo de Landing no coincide con el manifiesto, el pipeline se detiene y lo informa en `evidence/landing_integrity.json`. Landing es inmutable (ADR-002).

### 5. Ejecución completa

```bash
make pipeline       # run-all: verify-landing → bronze-batch → bronze-stream → reconcile → silver → gold → analytics → load → queries → report
```

Tarda **menos de 1 minuto** (42 s medidos, sin contar el arranque de Cassandra) en una laptop (Apple M-series, 4 cores para Spark). Cada paso se puede correr por separado:

```bash
make step S=silver
```

Pasos disponibles: `extract`, `profile`, `verify-landing`, `bronze-batch`, `bronze-stream`, `reconcile`, `silver`, `gold`, `analytics`, `load`, `queries` y `report`.

Para regenerar **todas** las evidencias (profiling, pipeline, idempotencia, salida de cqlsh y tests):

```bash
make evidence
```

### 6. Resultado esperado

| Dónde | Qué |
|---|---|
| `data/lake/{bronze,silver,gold,quarantine}/` | Tablas Parquet particionadas (inventario en `evidence/lake_inventory.md`) |
| `evidence/queries/Q*.txt`, `summary.json` | Las 5 consultas obligatorias (y variantes), con CQL, parámetros, filas y latencia |
| `evidence/queries/cqlsh_output.txt` | Las mismas consultas ejecutadas en `cqlsh` (`cql/queries.cql`) |
| `evidence/serving/load_report.json` | Filas de Gold enviadas contra filas en Cassandra, antes y después |
| `evidence/data_quality/` | Reporte DQ por regla, conteos de quarantine y muestras |
| `evidence/idempotency.md` | Conteos y duplicados antes y después de re-ejecutar |
| `evidence/lineage.md`, `evidence/catalog.json` | Linaje (mermaid) y catálogo con clasificación PII |
| `evidence/analytics/anomaly_evaluation.json` | Métricas del detector de anomalías |
| `data/_meta/runs/*.json`, `logs/pipeline.log` | Manifiesto por job (entradas, salidas, métricas, duración) y logs JSON |

Consultar Cassandra a mano:

```bash
make cqlsh          # luego: SELECT * FROM cloud_analytics.top_services_by_org_14d LIMIT 10;
```

### 7. Pruebas

```bash
make test           # pytest con Spark local (no requiere Cassandra); reporte en evidence/tests/
make idempotency    # re-ejecuta el pipeline y compara conteos y claves duplicadas
```

### 8. Limpieza y reinicio

| Comando | Efecto |
|---|---|
| `make clean` | Borra lake, checkpoints, `_meta` y logs. Conserva Landing y Cassandra |
| `make reset` | Borra todo lo generado, incluida Landing, y hace `DROP KEYSPACE` |
| `make down` | Detiene los contenedores. El volumen de Cassandra se conserva |
| `docker compose -f infra/docker-compose.yml down -v` | Detiene los contenedores y borra el volumen de Cassandra |

Corrida desde cero, como la que generó `evidence/`:

```bash
make reset && make data && make evidence
```

### 9. Solución de problemas

| Síntoma | Causa probable | Solución |
|---|---|---|
| `make up` no termina o Cassandra reinicia | Docker con poca memoria | Asignar ≥ 4 GB a Docker; Cassandra usa 1 GB de heap (`MAX_HEAP_SIZE`) |
| `NoHostAvailable` al cargar | Cassandra todavía arrancando | `make up` espera el healthcheck; reintentar. El cliente reintenta 10 veces |
| `Landing integrity check failed` | Archivo de Landing modificado o incompleto | `make reset && make data` |
| `java.lang.OutOfMemoryError` | Driver de Spark con poca memoria | `CPA__SPARK__DRIVER_MEMORY=3g make pipeline` |
| El streaming no procesa nada | El checkpoint ya consumió todos los archivos (comportamiento esperado e idempotente) | `make clean` para reprocesar desde cero |
| `Cassandra row counts do not match Gold` | Hay filas de una corrida con otros parámetros | `make reset`. Las cargas son upserts y no duplican, pero no borran filas viejas |
| Puerto 9042 ocupado | Otra instancia de Cassandra | Detenerla, o cambiar el puerto publicado en `infra/docker-compose.yml` |

### 10. Limitaciones conocidas

- **AstraDB**: el código y el notebook de Colab soportan AstraDB (ADR-003), pero la evidencia se generó contra Cassandra 4.1 local. Ver backlog D1.
- **Streaming simulado**: los eventos se leen de archivos JSONL con `trigger(availableNow)`. No hay un broker real (consigna §6.3).
- **Detector de anomalías**: con ~3 eventos por serie y día, los picos chicos (×3 a ×5) no se distinguen del ruido. Ver [`docs/analitica_ml.md`](docs/analitica_ml.md).
- **Revenue en ARS/EUR**: se aplica la tasa de cada factura tal como viene. La semántica de `subtotal` está pendiente de validar con el área de facturación (ADR-018, backlog D2).
- **Un único snapshot de maestros**: el SCD2 de organizaciones está implementado y probado con tests, pero el dataset no tiene cambios históricos.

## Estructura del repositorio

```text
README.md            objetivo, Quickstart y limitaciones
DECISIONS.md         ADRs
Makefile             entrada única a todos los comandos
config/              pipeline.yaml y .env.example (sin credenciales)
data/source/         dataset oficial (zip) y manifiesto SHA-256; el resto de data/ se regenera
src/cloud_analytics/ código: jobs/ (un módulo por paso), transforms/ (funciones puras), serving/, cli.py
cql/                 schema.cql y queries.cql (generado por el paso queries)
tests/               pruebas de transformaciones, calidad, SCD, anomalías, marts, config y Landing
notebooks/           exploración de Landing y quickstart de AstraDB en Colab
infra/               Dockerfile y docker-compose.yml
docs/                arquitectura, diccionario, serving, gobierno, ML, presentación, video y defensa
evidence/            salidas de la última corrida limpia
```

## Autor

Juan Ignacio Fernández Dinardo (legajo 62466): responsable de todos los componentes (ADR-022). Owners de negocio de cada mart en la matriz RACI de [`docs/gobierno.md`](docs/gobierno.md).
