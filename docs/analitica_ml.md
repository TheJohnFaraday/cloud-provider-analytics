# Analítica: detección de anomalías de costo

Versión 2.0 · 2026-12-07 · Decisión: ADR-011 · Código: `transforms/anomaly.py`, `jobs/gold.py`, `jobs/analytics.py` · Evidencia: [`evidence/analytics/anomaly_evaluation.json`](../evidence/analytics/anomaly_evaluation.json)

## 1. Problema

FinOps necesita saber cuándo el gasto diario de una organización en un servicio se dispara respecto de lo habitual, para avisarle al cliente antes de que llegue la factura. La consigna pide flags o scores con métodos justificados (z-score, MAD o percentiles) y métricas y limitaciones del componente.

El dataset **no tiene etiquetas** de anomalías, así que no se puede entrenar un modelo supervisado. El componente es un detector estadístico no supervisado y se evalúa con una inyección controlada.

## 2. Datos

- **Unidad de análisis**: costo diario por (org, servicio), desde `gold/org_daily_usage_by_service`. Son 262 series y 11.050 días-serie entre 2025-07-03 y 2025-08-31.
- **Series cortas y ruidosas**: la mediana es de 39 observaciones por serie, con ~3 eventos por día. El coeficiente de variación mediano es **0,64**, así que en un día normal el costo puede duplicarse o reducirse a la mitad respecto de la mediana.
- **Días sin uso**: no se rellenan con 0. Un día sin eventos no es "costo cero esperado" sino ausencia de medición, y rellenar bajaría artificialmente la línea base.

## 3. Método

Para cada (org, servicio), en orden de fecha:

1. **Línea base**: mediana de las 14 observaciones previas. No incluye el día evaluado, para que el pico no se esconda a sí mismo. La mediana tampoco se contamina con un pico anterior.
2. **Log-ratio**: `ln((costo + ε) / (base + ε))`. Lleva todas las series a la misma escala, sean de 1 USD o de 200 USD por día, absorbe cambios de nivel (recursos nuevos, tendencia) y hace simétricos los aumentos y las caídas.
3. **Score robusto**: `robust_z = 0,6745 · (lr − mediana(lr)) / MAD(lr)` dentro de la serie. Si MAD = 0 (serie plana), se usa 1,2533 × la desviación absoluta media, que es el estimador consistente.
4. **Flag**: `robust_z > 3,0`, con al menos 7 observaciones previas. Solo se marcan los aumentos.

Para comparar, se calculan sobre el mismo log-ratio un **z-score clásico** (> 3) y el **percentil 99** de la serie. El resultado queda en `gold/cost_anomaly_mart` (`is_anomaly`, `anomaly_score`, `expected_cost_usd`, `cost_delta_usd`). Cassandra lo sirve en `cost_anomaly_mart` (por org) y en `cost_anomalies_by_month` (consulta X1).

## 4. Evaluación por inyección controlada

1. Se eligen **200 celdas** (org, servicio, día) con historia suficiente, mediante un hash determinístico con semilla (`anomaly.injection_seed`). Es reproducible y no depende del particionado de Spark.
2. Sobre una **copia en memoria** de las series reales, el costo de esas celdas se multiplica por un factor de entre ×3 y ×10. Gold no se modifica.
3. Se vuelven a calcular los scores y se mide qué método recupera las celdas inyectadas.
4. Los días que ya estaban marcados en los datos sin modificar no los causó la inyección. Se informan dos precisiones:
   - **precision**: excluye esos días del conteo de falsos positivos.
   - **precision_conservative**: los cuenta como falsos positivos. Es una cota inferior.

### 4.1 Comparación de métodos

| Método | TP | FN | Recall | Precision | Precision conservadora | Días reales marcados |
|---|---:|---:|---:|---:|---:|---:|
| **MAD (robust z > 3,0)** | 60 | 140 | **0,30** | 1,00 | 0,60 | 43 (0,39 %) |
| z-score (> 3) | 2 | 198 | 0,01 | 1,00 | 0,50 | 2 |
| Percentil 99 | 75 | 125 | 0,375 | 1,00 | 0,46 | 151 (1,37 %) |

- **El z-score casi no detecta**: con ~40 observaciones por serie, la media y el desvío se inflan con el mismo pico que se quiere detectar (efecto *masking*).
- **El percentil 99 no sirve para alertar**: con menos de 100 observaciones, el p99 es el máximo de la serie, así que marca por construcción un día de cada serie, sea anómalo o no. Tiene más recall, pero genera 3,5 veces más alertas reales que el MAD.

### 4.2 Elección del umbral

Con la exclusión de días ya marcados, la precisión queda en ~1,0 para cualquier umbral: los picos inyectados no generan alertas falsas en otros días. Por eso el umbral se elige con un **criterio operativo**: el máximo recall que respete un **presupuesto de alertas** de ≤ 0,5 % de los días-serie reales (`anomaly.alert_budget`). Equivale a ~1 alerta por día para toda la plataforma, un volumen que un analista de FinOps puede revisar.

| Umbral MAD | Recall | F1 | Días reales marcados | Tasa de alertas | ¿Dentro del presupuesto? |
|---:|---:|---:|---:|---:|:-:|
| 2,5 | 0,46 | 0,63 | 64 | 0,58 % | ✗ |
| **3,0** | **0,30** | **0,46** | **43** | **0,39 %** | ✅ |
| 3,5 | 0,175 | 0,30 | 29 | 0,26 % | ✅ |
| 4,0 | 0,065 | 0,12 | 17 | 0,15 % | ✅ |
| 5,0 | 0,015 | 0,03 | 5 | 0,05 % | ✅ |

El job calcula el umbral recomendado (`recommended_mad_threshold` = 3,0) y escribe un warning en el log si difiere del configurado. El 3,5 de Iglewicz & Hoaglin, pensado para datos aproximadamente normales, es demasiado conservador para series tan ruidosas.

### 4.3 Recall según el tamaño del pico (MAD 3,0)

| Multiplicador | Inyectados | Detectados | Recall |
|---|---:|---:|---:|
| ×3 a ×5 | 68 | 7 | 0,10 |
| ×5 a ×7 | 54 | 15 | 0,28 |
| ×7 a ×10 | 78 | 38 | 0,49 |

**Lectura para negocio**: el detector casi no se equivoca cuando alerta, y detecta la mitad de los picos de 7 a 10 veces el gasto habitual. Los picos de 3 a 5 veces quedan dentro de la variabilidad normal de series con tan pocos eventos por día. Ningún método puramente estadístico los separa del ruido sin multiplicar las falsas alarmas.

## 5. Resultados sobre los datos reales

Se marcaron 43 días-serie (0,39 %). Los de mayor score son picos de entre 12 y 22 veces el costo esperado. Por ejemplo, `org_ujv6oh9s` / database el 2025-07-19: 142,77 USD contra 6,44 esperados. Se pueden consultar en Cassandra con la consulta X1.

## 6. Limitaciones y próximos pasos

| Limitación | Impacto | Próximo paso |
|---|---|---|
| Series con ~3 eventos por día (CV 0,64) | Los picos chicos no se detectan | Agregar por semana para series de bajo volumen, o modelar el costo por evento |
| Evaluación con picos multiplicativos sintéticos | No mide drift gradual ni cambios de nivel sostenidos | Agregar inyección de rampas y un detector de cambio de nivel (CUSUM) |
| Detector batch (Lambda batch layer) | La alerta llega con la corrida diaria | Detector online en el speed layer con estado por serie (backlog D5) |
| Las primeras 7 observaciones de cada serie no se evalúan | Una org nueva no tiene alertas en su primera semana | Usar como línea base inicial la de organizaciones similares (industria y plan) |
| Sin etiquetas reales | Las métricas dependen de la inyección | Registrar el feedback de FinOps sobre cada alerta para tener etiquetas |
