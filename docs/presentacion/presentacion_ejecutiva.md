---
marp: true
theme: default
paginate: true
size: 16:9
title: Cloud Provider Analytics · Presentación ejecutiva
style: |
  section { font-size: 26px; }
  h1 { color: #1d4ed8; }
  h2 { color: #1e3a8a; }
  table { font-size: 20px; }
  .small { font-size: 18px; color: #475569; }
---

# Cloud Provider Analytics

## Del evento de uso a la decisión de FinOps, Soporte y Producto

Proyecto integrador · Big Data · ITBA 2C 2026
Juan Ignacio Fernández Dinardo · legajo 62466
Evaluación final · 07/12/2026

<span class="small">Para exportar: `npx @marp-team/marp-cli docs/presentacion/presentacion_ejecutiva.md --pdf --allow-local-files`</span>

---

## 1. Contexto de negocio

Un proveedor cloud registra cada consumo de sus clientes (compute, storage, database, networking, analytics y GenAI), además de facturas, tickets, encuestas y marketing.

| Área | Pregunta | Hoy, sin la plataforma |
|---|---|---|
| **FinOps** | ¿Cuánto gasta cada cliente, en qué, cuánto facturamos y hay gastos anómalos? | Planillas mensuales; el gasto anómalo se ve en la factura |
| **Soporte** | ¿Cumplimos el SLA de los tickets críticos? | Reportes manuales |
| **Producto** | ¿Cuánto se usa GenAI y a qué costo por token? | Sin medición (los tokens aparecen recién en el schema v2) |

**Objetivo**: responder las 5 consultas en milisegundos, con datos confiables, trazables y reproducibles.

---

## 2. Propuesta de ingeniería

- **Lambda**: un *batch layer* que recalcula todo con exactitud y un *speed layer* que publica el uso horario casi en tiempo real.
- **Data lake por capas en Parquet**: Landing (inmutable) → Bronze (crudo tipado) → Silver (conformado) → Gold (marts por dominio).
- **Serving query-first** en Cassandra/AstraDB: una tabla por consulta, sin joins ni `ALLOW FILTERING`.
- **Calidad y gobierno desde el diseño**: reglas declarativas, quarantine con motivo, manifiestos, linaje, PII seudonimizada.
- **Reproducible**: `make reset && make data && make evidence` regenera todo desde el zip oficial.

---

## 3. Arquitectura

![w:1150](arquitectura.svg)

---

## 4. Tecnologías y por qué

| Componente | Elección | Por qué |
|---|---|---|
| Procesamiento | **PySpark 3.5.3** (batch + Structured Streaming) | Un solo motor para los dos layers; escala de una laptop a un cluster |
| Almacenamiento | **Parquet** particionado | Columnar, comprimido y estándar (lo fija la consigna) |
| Serving | **Cassandra 4.1** / AstraDB | Lecturas por clave en ms; AstraDB es la opción administrada |
| Ejecución | **Docker Compose** + Makefile | Mismo entorno para el desarrollo y la evaluación |
| Calidad / metadatos | Código propio (reglas, manifiestos, linaje) | Liviano, versionado y verificable en el repo |

22 decisiones registradas como ADR en `DECISIONS.md`, incluidas las correcciones a la entrega 1.

---

## 5. Proceso: del dato fuente a la consulta

1. **Landing**: zip oficial → verificación SHA-256 de cada archivo (si algo cambió, el pipeline se detiene).
2. **Bronze**: 7 maestros CSV tipados; 120 archivos JSONL leídos como stream (30 micro-batches).
3. **Streaming**: esquema explícito, watermark de 61 días, dedupe por `event_id`, checkpoint. **0 eventos perdidos.**
4. **Silver**: normalización (servicios, regiones, planes), 41 reglas de calidad, SCD2, email → SHA-256, features v1/v2.
5. **Gold**: 8 marts por dominio y scoring de anomalías.
6. **Serving**: upsert a 10 tablas; las 5 consultas se ejecutan y se guardan como evidencia.

---

## 6. Hallazgos que cambiaron el diseño

| Hallazgo (profiling) | Decisión |
|---|---|
| Los eventos **no llegan en orden**: hasta 60 días de atraso entre archivos | Watermark de 61 días (E1 decía 2 h) + reconciliación batch |
| 4,7 % de eventos con valor pero **sin unidad**; 211 con **costo < −0,01** | Quarantine con motivo, no se descartan en silencio |
| 160 facturas USD con **tasa ≠ 1**; 13 con **subtotal negativo** | Tasa forzada a 1 y signo corregido, ambos con flag auditable |
| NPS es un **índice** (−100 a 100), no un score 0-10 | Rango corregido; 19 encuestas sin score a quarantine |
| Tokens GenAI solo desde el **schema v2** | `NULL` = "no medido", nunca 0 |

---

## 7. Resultados: volumen y calidad

| Capa | Resultado |
|---|---|
| Eventos | 43.200 leídos → **40.956 válidos** en Silver · 2.244 en quarantine (5,2 %) |
| Maestros | 80 orgs · 800 usuarios · 400 recursos · 1.000 tickets · 240 facturas |
| Gold | 11.050 filas org-día-servicio · 15.599 rankings · 1.131 días GenAI |
| Serving | 10 tablas cargadas; filas Gold = filas Cassandra |
| Idempotencia | Re-ejecución completa: **mismos conteos, 0 duplicados** |
| Pruebas | **28 tests** unitarios en verde |

---

## 8. Las 5 consultas, desde Cassandra

| # | Consulta | Tabla (partition → clustering) | Filas | ms |
|---|---|---|---:|---:|
| Q1 | Costo y requests diarios por org y servicio | `org_id` → fecha, servicio | 34 | 1,1 |
| Q2 | Top-5 servicios, últimos 14 días | `(org_id, fecha)` → rank | 5 | 0,5 |
| Q3 | Tickets críticos y SLA breach, 30 días | `severity` → fecha | 15 | 0,7 |
| Q4 | Revenue mensual en USD | `org_id` / `scope` → mes | 3 | 0,6 |
| Q5 | Tokens GenAI y costo por día | `org_id` → fecha | 11 | 0,6 |

Revenue de la plataforma: **USD 67,4 k (jun) · 55,7 k (jul) · 60,9 k (ago)**.
Q2 se verifica contra la suma de Q1: diferencia 0,00 USD.

---

## 9. Analítica: anomalías de costo

- **Método**: costo diario vs. mediana de los 14 días previos; score robusto (MAD) sobre el log-ratio.
- **Evaluación sin etiquetas**: se inyectaron 200 picos (×3 a ×10) sobre copias de las series reales.

| Método | Recall | Alertas reales |
|---|---:|---:|
| **MAD (elegido)** | **0,30** | 43 (0,39 %) |
| z-score | 0,01 | 2 |
| Percentil 99 | 0,38 | 151 (1,4 %) |

- Umbral elegido por **presupuesto de alertas**: ~1 por día para toda la plataforma.
- Detecta **la mitad de los picos de ×7 a ×10**; los de ×3 a ×5 quedan dentro del ruido (~3 eventos por día).

---

## 10. Gobierno

- **Calidad**: 41 reglas (quarantine o flag), con reporte por regla y muestras.
- **Metadatos**: un manifiesto por corrida (entradas, salidas, filas, duración y estado) y un catálogo con clasificación de PII.
- **Linaje**: una arista por salida (`lineage.jsonl`), dibujada en mermaid.
- **Seguridad**: email → SHA-256 con sal secreta; secretos solo por variables de entorno; sin PII en serving.
- **Observabilidad**: logs JSON, progreso de cada micro-batch y descartes por watermark.

---

## 11. Limitaciones y próximos pasos

| Limitación | Próximo paso |
|---|---|
| Evidencia contra Cassandra local; AstraDB no validado en vivo | Correr el notebook de Colab contra Astra (D1) |
| Semántica de `subtotal` en ARS/EUR sin confirmar | Validar con el área de facturación (D2) |
| Detector batch; picos chicos se pierden en el ruido | Detector online en el speed layer (D5) |
| Bronze con muchos archivos chicos (1 por micro-batch y día) | Compactación periódica (D3) |
| Streaming simulado con archivos | Kafka + Spark en cluster en producción |

---

## 12. Cierre

- **End-to-end funcionando**: batch + streaming → lake → Cassandra → 5 consultas en < 2 ms.
- **Confiable**: 0 eventos perdidos, quarantine auditable, idempotente.
- **Trazable**: cada número de esta presentación sale de `evidence/` y se regenera con un comando.

**Demo**: `make reset && make data && make pipeline` → `make cqlsh`

¿Preguntas?
