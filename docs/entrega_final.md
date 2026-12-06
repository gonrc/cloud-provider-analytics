# Cloud Provider Analytics · Entrega final: MVP integrado

Big Data (72.80) · ITBA · 2.º cuatrimestre 2026 · Prof. Diego Mosquera

Grupo 9: Nicolás Martín Amarilla Díaz, Francisco Cattaneo, Juan Manuel Rilo y Gonzalo Ruiz Camauer · 06/12/2026 · rama `final-mvp`

El pipeline corre de punta a punta con un comando, `make pipeline`: Landing → Bronze → Silver → Gold → Cassandra, con la ingesta batch de los maestros, el streaming de eventos, siete marts y seis tablas de Cassandra que responden las cinco consultas del enunciado y la de anomalías. Para esta entrega, además, todo corre solo en GitHub Actions: en cada push, una máquina limpia levanta Cassandra 5.0 en un contenedor y corre los tests, el test de integración, el pipeline completo, los experimentos y la prueba de idempotencia. Todos los números de este documento salen del CI: los archivos de `evidence/final/` los commiteó el propio workflow, y el registro completo de la corrida del pipeline es `evidence/runs/20261206T204706Z-15c0a1_pipeline.json`. En el runner de GitHub (4 núcleos), el pipeline completo tarda 2 minutos y medio y el CI entero unos 15.

## Checklist de la consigna (4.4) y de la rúbrica

| # | Punto de la consigna | Dónde está |
|---|---|---|
| 29 | Pipeline completo desde las fuentes hasta el consumo | [Sección 3](#3-qué-hace-cada-capa): ocho fuentes, siete marts, seis tablas; `make pipeline` y el job `pipeline` del CI |
| 30 | Arquitectura consistente con la implementación | [Sección 2](#2-arquitectura-implementada): cada caja del diagrama es un módulo de `src/cpa/` |
| 31 | Procesamiento batch y streaming operativo y evidenciado | [Sección 3](#3-qué-hace-cada-capa), registro de la corrida y `streaming_progreso.csv` |
| 32 | Persistencia y consultas de serving funcionales | [Sección 4](#4-serving-query-first): seis consultas con su salida y su comparación contra el lake (E7) |
| 33 | Analítica integrada | [Sección 4](#4-serving-query-first) (tabla de anomalías) y experimentos E3 y E11 |
| 34 | Calidad, gobierno, seguridad, metadatos y linaje | [Sección 6](#6-gobierno-pruebas-y-reproducibilidad) y [`gobierno.md`](gobierno.md) |
| 35 | Configuración externa, instrucciones de ejecución y manejo de errores | `config/settings.toml`, [README](../README.md) y [sección 6](#6-gobierno-pruebas-y-reproducibilidad) |
| 36 | Pruebas o evidencias que verifiquen el comportamiento | [Sección 6](#6-gobierno-pruebas-y-reproducibilidad): 66 tests y el CI |
| 37 | Documentación técnica y presentación ejecutiva | Este documento, `DECISIONS.md`, `gobierno.md` y [`presentacion_ejecutiva.pdf`](presentacion_ejecutiva.pdf) |
| 38 | Defensa oral remota con participación de todos | [`guion_video.md`](guion_video.md) |

| Dimensión de la rúbrica | Peso | Dónde se ve |
|---|---|---|
| Funcionamiento end-to-end | 25% | Job `pipeline` del CI: de Landing a las seis consultas en una máquina limpia, con todos los controles en verde |
| Coherencia arquitectónica | 15% | Diagrama final, `DECISIONS.md` (D-01 a D-20) |
| Procesamiento | 15% | Secciones 3 y 5 (E1, E2, E4, E10) |
| Persistencia y serving | 10% | Sección 4, D-14, D-17, D-18; E7 a E9 |
| Analítica | 10% | D-11, E3, E11 |
| Gobierno y calidad | 10% | `gobierno.md`, quarantine, reconciliaciones |
| Ingeniería y reproducibilidad | 10% | Tests, CI, idempotencia (E6) |
| Defensa | 5% | Guion y esta sección 1 |

## 1. Qué cambió desde la entrega 2

La devolución de la entrega 2 (9,30 de rúbrica) marcó dos dimensiones en 8,5 y pidió "elevar el mismo estándar al serving": que Cassandra sea un producto del diseño de consultas, no un lugar al que se manda un DataFrame para terminar el trabajo en el cliente. La respuesta completa, observación por observación, está en [`plan_de_correcciones.md`](plan_de_correcciones.md).

| Observación | Qué se hizo | Evidencia |
|---|---|---|
| El serving se apoya en pandas y en el driver | La carga corre en los executors; al driver de Spark solo vuelve un resumen por tarea (D-18) | E9; `filas_por_el_driver = 0` en el registro de cada carga |
| El top-N no tiene un modelo query-first dedicado | Ranking precalculado en Spark por fecha de corte; la consulta es `LIMIT N` sobre una partición (D-17) | E8 |
| Cassandra como producto del diseño de consultas | Las consultas se escriben una vez en `queries.py` y cada tabla sale de su consulta; un test de contrato lo verifica (D-14 revisada) | `tests/test_serving_model.py`, E7 |
| Defender los 211 costos negativos como regla de negocio | D-16, con el perfil de los eventos y el impacto de cada alternativa | E10 |
| Más cobertura y automatización | De 10 a 66 tests (56 unitarios y 10 de integración), test de integración de Landing a Cassandra y GitHub Actions (D-20) | `tests/`, `.github/workflows/ci.yml` |

Además se completó el backlog obligatorio: Silver de tickets, los marts de revenue, tickets y GenAI, las consultas 3 a 5, las anomalías en Cassandra y la documentación final ([`backlog.md`](backlog.md)).

## 2. Arquitectura implementada

![Arquitectura final: lo que está implementado](img/arquitectura_final.svg)

| Módulo | Responsabilidad |
|---|---|
| `landing.py` | Extrae el zip a Landing y verifica cada archivo contra su SHA-256 |
| `bronze.py` | Los siete CSV a Bronze, con esquema explícito |
| `streaming.py` | Eventos a Bronze con Structured Streaming, y el foreachBatch de la capa speed |
| `silver.py` | Reglas, deduplicación, tardíos, tipo de cambio, tickets, joins |
| `gold.py` | Los siete marts y sus reconciliaciones |
| `queries.py` | Las seis consultas, escritas una sola vez |
| `serving.py` | Modelo de Cassandra, carga desde los executors y ejecución de las consultas |
| `reference.py` | La respuesta de cada consulta calculada desde Silver, para E7 y el test de integración |
| `pipeline.py` | Encadena todo en el orden de la arquitectura Lambda |

Ningún componente del diagrama es aspiracional.

## 3. Qué hace cada capa

| Capa | Entra | Sale | Quarantine | Partición |
|---|---|---|---|---|
| Bronze batch (7 CSV) | 4.112 filas | 4.112 | 0 | `ingest_date` (facturación por `month`) |
| Bronze streaming | 43.200 eventos, 120 archivos | 43.200 en 12 micro-lotes | 0 | `ingest_date` / `batch_id` |
| Silver de eventos | 43.200 | 42.989 (39.376 tardíos, ninguno descartado) | 211 (`costo_negativo`, D-16) | `event_date` |
| Silver de facturación | 240 | 227 | 13 (`subtotal_negativo`) | `month` |
| Silver de tickets | 1.000 | 1.000: 240 abiertos, 40 con CSAT fuera de rango pasado a nulo | 0 | sin partición |
| Silver de customers, resources y users | 80 / 400 / 800 | 80 / 400 / 800 | 0 | sin partición, versión vigente |
| Gold `org_daily_usage_by_service` | 42.989 eventos | 11.050 filas, 148.351,58 USD | | `usage_date` |
| Gold `cost_anomaly_mart` | 11.050 | 11.050, 63 días marcados | | `usage_date` |
| Gold `org_top_services_14d` | 11.050 | 15.599 filas en 60 fechas de corte | | `as_of_date` |
| Gold `revenue_by_org_month` | 227 facturas válidas y 13 en quarantine | 240 filas, 172.252,22 USD | | `month` |
| Gold `tickets_by_org_date` | 1.000 tickets | 984 filas | | `ticket_date` |
| Gold `tickets_daily_by_severity` | 984 | 575 filas: 115 días × 4 severidades y `all` | | `severity` |
| Gold `genai_tokens_by_org_date` | 11.050 | 1.131 filas, 2.545.481 tokens | | `usage_date` |
| Cassandra, seis tablas | 28.658 filas de Gold | 28.658, 0 errores, 0 filas por el driver | | ver sección 4 |

La corrida tiene 27 controles y pasan todos: los conteos de cada capa, la reconciliación de cada mart (por ejemplo, Gold suma 148.351,58 USD, lo mismo que Silver; el top-N de la última ventana suma 34.375,96 USD, lo mismo que el mart diario en esos 14 días; revenue suma 172.252,22 USD, lo mismo que Silver de facturación) y la carga y el conteo de cada tabla de Cassandra.

En Bronze y Silver, lo que entra es igual a lo que sale más lo que va a quarantine; en Gold, cada mart se reconcilia contra Silver ([`gobierno.md`](gobierno.md), controles).

**Streaming.** Lee el directorio con el esquema explícito, 10 archivos por lote, con watermark de 1 hora sobre `ingest_ts`, `dropDuplicatesWithinWatermark(["event_id"])` y checkpoint propio. El foreachBatch escribe Bronze en la partición de su lote, recalcula Silver y Gold de las fechas que tocó y recarga esas fechas en la tabla de la consulta 1. Los tardíos no se descartan: quedan marcados con `is_late` y se cuentan en `late_events` (D-06, D-13, D-15; experimentos E1 y E2 de la entrega 2, que se vuelven a correr en el CI).

**Reglas de calidad (Silver).** Con quarantine: `event_id` nulo o repetido; costo menor a -0,01 (D-16); `value` no numérico; recurso inexistente o inconsistente; subtotal negativo en facturación; ticket de una organización inexistente o resuelto antes de crearse. Con flag, sin sacar la fila: `unit` completada desde `metric`, costo entre -0,01 y 0, tipo de cambio de USD forzado a 1, créditos nulos, NPS y CSAT fuera de rango.

**Marts de Gold.**

| Mart | Grano | Para |
|---|---|---|
| `finops/org_daily_usage_by_service` | organización × día × servicio | Consulta 1 y base de los demás marts de uso |
| `finops/cost_anomaly_mart` | organización × día × servicio | Anomalías (D-11) |
| `finops/org_top_services_14d` | organización × fecha de corte × servicio, con el puesto | Consulta 2 (D-17) |
| `finops/revenue_by_org_month` | organización × mes | Consulta 4, con las facturas en quarantine a la vista |
| `support/tickets_by_org_date` | organización × día × severidad, con sumas | Base de soporte |
| `support/tickets_daily_by_severity` | día × severidad, calendario completo y `all` | Consulta 3 (D-19) |
| `product/genai_tokens_by_org_date` | organización × día | Consulta 5, con los dos costos de D-12 |

## 4. Serving query-first

Keyspace `cloud_analytics`, seis tablas (`cql/schema.cql`). Las consultas están en `src/cpa/queries.py`; `cql/queries.cql` se genera desde ahí y la salida completa de la corrida está en [`evidence/final/consultas_cql.txt`](../evidence/final/consultas_cql.txt).

| # | Pregunta | Tabla | Clave primaria | Qué lee Cassandra |
|---|---|---|---|---|
| 1 | Costos y requests diarios por servicio en un rango | `org_daily_usage_by_service` | `((org_id), usage_date DESC, service)` | Un tramo contiguo de una partición |
| 2 | Top-N servicios por costo en 14 días | `org_top_services_14d` | `((org_id), as_of_date DESC, cost_rank)` | Las primeras N filas de una fecha de corte |
| 3 | Tickets críticos y tasa de SLA, últimos 30 días | `support_daily_tickets` | `((severity), ticket_date DESC)` | 30 filas de una partición |
| 4 | Revenue mensual en USD | `revenue_by_org_month` | `((org_id), month DESC)` | Una partición entera |
| 5 | Tokens de GenAI y costo estimado por día | `genai_tokens_by_org_date` | `((org_id), usage_date DESC)` | Un tramo contiguo de una partición |
| An | Anomalías de un día, de mayor a menor | `cost_anomalies_by_date` | `((usage_date), anomaly_score DESC, org_id, service)` | Una partición |

Reglas del modelo, verificadas por `tests/test_serving_model.py`: cada consulta fija toda la clave de partición por igualdad; el resto de las restricciones es un prefijo del clustering con a lo sumo un rango al final; ninguna usa `ALLOW FILTERING`, `IN`, `GROUP BY`, `ORDER BY` ni agregados. Todo lo que no es leer (sumas, ventanas, rankings, scores) lo calcula Spark en Gold.

La organización de ejemplo es la de mayor costo total (`org_53lc58dr`) y la fecha de corte es el último día con datos (31/08/2025).

**Consulta 2**, la que cambió por la devolución. Cassandra devuelve el top-3 ya ordenado:

```sql
SELECT cost_rank, service, window_cost_usd, share_of_org_cost, days_with_usage, window_start
FROM cloud_analytics.org_top_services_14d
WHERE org_id = 'org_53lc58dr' AND as_of_date = '2025-08-31'
LIMIT 3;
```

| cost_rank | service | window_cost_usd | share_of_org_cost | days_with_usage | window_start |
|---|---|---|---|---|---|
| 1 | analytics | 282,0746 | 0,2751 | 13 | 2025-08-18 |
| 2 | genai | 271,2743 | 0,2646 | 11 | 2025-08-18 |
| 3 | compute | 237,4770 | 0,2316 | 12 | 2025-08-18 |

Es el mismo resultado que en la entrega 2, pero ahora sin `IN`, sin `GROUP BY` y sin ordenar en el cliente, y con la participación de cada servicio en el costo de la organización.

**Consulta 4.** Revenue de los tres meses de la organización; junio se facturó en euros y se convirtió a USD (D-10):

| month | invoices | currencies | subtotal_usd | credits_usd | taxes_usd | revenue_usd | invoices_in_quarantine |
|---|---|---|---|---|---|---|---|
| 2025-08-01 | 1 | USD | 217,58 | 0 | 45,69 | 263,27 | 0 |
| 2025-07-01 | 1 | USD | 482,04 | 0 | 101,23 | 583,27 | 0 |
| 2025-06-01 | 1 | EUR | 1.160,575 | 0 | 243,7198 | 1.404,2948 | 0 |

**Anomalías del 17/07/2025**, de la más anómala a la menos:

| anomaly_score | org_id | service | daily_cost_usd | baseline_daily_cost_usd | history_days |
|---|---|---|---|---|---|
| 7,551 | org_874frhoc | networking | 27,651 | 1,708 | 31 |
| 6,471 | org_pnsm43d8 | storage | 56,6704 | 3,213 | 36 |
| 4,206 | org_kdgigatj | compute | 251,643 | 28,9976 | 57 |

Las otras tres, en una línea cada una:

- **Consulta 1:** 34 filas, del 31/08 al 25/08 y por servicio dentro de cada día, con costo, requests, horas de CPU, GB-hora y eventos.
- **Consulta 3:** 30 filas, una por día aunque no haya tickets: 17 tickets críticos en el período, ninguno con el SLA incumplido y 5 todavía abiertos. La tasa de incumplimiento queda nula en los días sin tickets, no en cero.
- **Consulta 5:** 11 días con uso de GenAI en los 14, con los tokens, el costo estimado por tokens (de 0,003 a 0,011 USD por día) y el costo registrado por los eventos (de 1,82 a 55,45 USD). La diferencia es la de D-12: el costo de los eventos no corresponde a los tokens.

**Carga.** Spark reparte cada mart por la clave de partición de Cassandra y cada tarea escribe su parte desde el executor con el driver de Python, con sentencias preparadas y 64 escrituras en vuelo. Al driver de Spark solo vuelve un resumen por tarea. Las tablas cuyo clustering es un valor calculado (`cost_rank`, `anomaly_score`) se reemplazan por partición, con un `DELETE ... USING TIMESTAMP t` y los `INSERT` con `t + 1` (D-18).

| Tabla | Filas | Tareas | Particiones reemplazadas | Segundos | Errores | Filas por el driver |
|---|---|---|---|---|---|---|
| `org_daily_usage_by_service` | 11.050 | 8 | | 1,3 | 0 | 0 |
| `org_top_services_14d` | 15.599 | 8 | 4.796 | 2,6 | 0 | 0 |
| `support_daily_tickets` | 575 | 8 | | 0,5 | 0 | 0 |
| `revenue_by_org_month` | 240 | 8 | | 0,5 | 0 | 0 |
| `genai_tokens_by_org_date` | 1.131 | 8 | | 0,6 | 0 | 0 |
| `cost_anomalies_by_date` | 63 (solo los días marcados) | 8 | 60 | 1,2 | 0 | 0 |

Después de cada carga, `COUNT(*)` de la tabla tiene que dar las filas del mart.

## 5. Experimentos

Mismo formato que en las entregas anteriores: decisión, hipótesis, ejecución, evidencia y conclusión. E1 a E4 son los de la entrega 2, que el CI vuelve a correr sobre el código final; E5 queda reemplazado por E7, y E6 es la idempotencia. Los archivos están en `evidence/final/`.

### E1. Duplicados: dos capas de deduplicación (entrega 2, se repite)

**Decisión.** Deduplicar en streaming con un watermark de 1 hora de llegada (D-06) y volver a deduplicar en Silver por `event_id`.

**Evidencia** (`exp_e1_duplicados.csv`). Con un reenvío de 360 eventos dentro de la ventana, el streaming descarta los 360 y Bronze queda en 43.200. Con el reenvío fuera de la ventana, pasan a Bronze (43.560) y Silver los manda a quarantine como duplicados. Silver queda en 42.989 en los dos casos.

**Conclusión.** Igual que en la entrega 2: el streaming saca el duplicado típico con estado acotado y Silver cubre el resto.

### E2. El patrón de clase sobre estos datos (entrega 2, se repite)

**Decisión.** No agregar por fecha de evento en streaming: la capa speed recalcula las fechas que toca cada lote (D-15).

**Evidencia** (`exp_e2_patron_de_clase.csv`). Con watermark sobre la fecha del evento, ventana de un día y modo append, se pierde el 83,6% de los eventos con 1 hora de watermark y el 85,6% con 7 días. El diseño Lambda no pierde ninguno y suma 148.351,58 USD.

**Conclusión.** Cada archivo trae los 60 días; recalcular por fecha es la única forma de no perder eventos.

### E3. Umbral de anomalías (entrega 2, se repite)

**Evidencia** (`exp_e3_umbral_anomalias.csv`): de 11.050 días, el umbral 2,5 marca 99; 3, 83; 3,5, 63 (0,57%, en 38 organizaciones); 4, 47; 5, 20. Con una línea base por servicio, que compara a cada organización con todas las demás, se marcan 59 y 46 coinciden.

**Conclusión.** El resultado cambia de forma gradual con el umbral. Sin etiquetas no se mide precisión: el umbral queda como parámetro.

### E4. Archivos por zona (entrega 2, ampliado)

**Evidencia** (`exp_e4_archivos_por_zona.csv`). Las 23 tablas del lake, incluidos los marts nuevos, tienen un archivo por partición. Los marts nuevos quedan en archivos de 4 a 10 KB porque la muestra es chica; el más fragmentado es `tickets_by_org_date`, con 115 particiones diarias de 4,9 KB.

**Conclusión.** Al volumen del supuesto de escala cada partición diaria tendría cientos de megabytes. Con este volumen, `tickets_by_org_date` podría particionarse por mes; queda junto a la compactación de quarantine ([backlog](backlog.md), ítem 10).

### E6. Idempotencia

**Decisión.** Toda escritura es idempotente: overwrite de particiones en el lake, una partición por micro-lote en Bronze de eventos (D-13), upsert por clave primaria en Cassandra y reemplazo por partición en las tablas con clustering calculado (D-18).

**Hipótesis.** Re-ejecutar el pipeline no cambia ningún conteo, ni siquiera después de borrar el checkpoint.

**Ejecución.** `make idempotencia` toma 31 conteos (las tablas de Bronze, Silver, Gold y quarantine, las seis tablas de Cassandra, el costo total de Gold y los `event_id` distintos de Silver), corre el pipeline completo dos veces, la segunda con el checkpoint borrado, y vuelve a contar.

**Evidencia** (`idempotencia.csv`). Los 31 conteos dan lo mismo en los tres momentos. Con el mismo checkpoint, el streaming no procesa ningún lote; sin checkpoint vuelve a procesar los 12, pero cada uno cae en su misma partición `batch_id`.

**Conclusión.** El pipeline, Cassandra incluida, se puede reprocesar sin duplicar ni dejar filas viejas.

### E7. Cassandra contra el lake

**Decisión.** Cada consulta la responde Cassandra tal cual, sin trabajo en el cliente (D-14).

**Hipótesis.** Cada consulta devuelve, en el mismo orden, lo que se calcula desde Silver sin pasar por los marts, y Cassandra lee solo las filas que devuelve.

**Ejecución.** `reference.py` calcula la respuesta de cada consulta desde Silver (salvo anomalías, cuyo score solo existe en Gold) y la compara, fila por fila y en orden, con la salida de Cassandra. El tracing de Cassandra dice cuántas filas leyó.

**Evidencia** (`exp_e7_serving_vs_lake.csv`):

| Consulta | Usuario | Filas en Cassandra | Filas desde Silver | Mismos valores y orden | Filas que leyó Cassandra |
|---|---|---|---|---|---|
| 1 | FinOps | 34 | 34 | Sí | 34 |
| 2 | FinOps | 3 | 3 | Sí | 3 |
| 3 | Soporte | 30 | 30 | Sí | 30 |
| 4 | FinOps | 3 | 3 | Sí | 3 |
| 5 | Producto | 11 | 11 | Sí | 11 |
| Anomalías | FinOps | 3 | 3 | Sí | 3 |

Las seis responden en alrededor de 1 ms (mediana de varias ejecuciones; los tiempos varían un poco entre corridas del CI, los conteos no).

**Conclusión.** Las seis consultas son correctas y Cassandra no lee nada que no devuelva. El test de integración hace la misma comparación sobre la muestra en cada push.

### E8. Top-N: la tabla de la entrega 2 contra la nueva

**Decisión.** Precalcular el ranking en Spark y guardarlo en una tabla por fecha de corte (D-17).

**Hipótesis.** La tabla de la entrega 2 obliga a Cassandra a leer cada día de cada servicio de la ventana y al cliente a ordenar; la nueva lee N filas y las devuelve en orden.

**Ejecución.** Se carga la tabla de la entrega 2 (`org_service_daily_cost`) en un keyspace aparte y se corren las dos consultas para el top-3 de la organización de ejemplo al 31/08, con tracing.

**Evidencia** (`exp_e8_top_n_v1_vs_v2.csv`):

| Modelo | Filas que leyó Cassandra | Tombstones | Filas devueltas | Trabajo en el cliente | Top-3 |
|---|---|---|---|---|---|
| Entrega 2: `IN` + `GROUP BY` | 68 | 0 | 6 | ordenar 6 sumas y cortar en 3 | analytics > genai > compute |
| Final: ranking precalculado | 3 | 1 | 3 | ninguno | analytics > genai > compute |

**Conclusión.** El resultado es el mismo y la latencia, a este tamaño, también (alrededor de 1 ms). Lo que cambia es el trabajo: en la versión de la entrega 2 crece con los días de la ventana por los servicios de la organización, y el orden lo resuelve el cliente; en la final son siempre N filas, ya ordenadas. El tombstone es el costo del reemplazo por partición de D-18: uno por fecha de corte, hasta que Cassandra compacta.

### E9. Carga: el driver contra los executors

**Decisión.** Cargar desde los executors, sin pandas ni el driver de Spark (D-18).

**Hipótesis.** Desde los executors no pasa ninguna fila por el driver, y tarda lo mismo o menos que juntar el mart en pandas y escribir desde el driver.

**Ejecución.** El mart diario (11.050 filas) se carga dos veces en una tabla vacía: como en la entrega 2 (`toPandas()` y escritura desde el driver) y como ahora.

**Evidencia** (`exp_e9_carga_driver_vs_executors.csv`):

| Camino | Filas | Filas por el driver | Tareas que escriben | Segundos | Errores |
|---|---|---|---|---|---|
| Entrega 2: `toPandas()` y escritura desde el driver | 11.050 | 11.050 | 1 | 1,8 | 0 |
| Final: `mapPartitions` en los executors | 11.050 | 0 | 8 | 1,3 | 0 |

**Conclusión.** A este tamaño los tiempos son parecidos (en otra corrida del CI dieron 2,2 y 1,6 segundos). La diferencia es cómo escala: en el camino de la entrega 2, el mart entero tiene que entrar en la memoria del driver y escribe un solo proceso; en el final, cada executor escribe su parte y el trabajo crece con el clúster.

### E10. La regla `costo_negativo`

**Decisión.** Un costo menor a -0,01 en un evento de uso es un error de la fuente y va a quarantine (D-16).

**Hipótesis.** Esos eventos no son créditos: traen consumo positivo, y sumarlos dejaría días de Gold con costo negativo.

**Ejecución.** Se perfilan los 211 eventos desde quarantine (registro original) y se calcula qué pasaría en Gold si se sumaran.

**Evidencia** (`exp_e10_regla_costo_negativo.csv`):

| Medida | Valor |
|---|---|
| Eventos | 211 |
| Costo total | -917,60 USD, el 0,62% del costo válido |
| Mínimo y mediana | -154,46 y -1,29 USD |
| Con consumo positivo / sin `value` | 207 / 4 |
| Organizaciones, servicios, métricas y días | 67, 6, 3 y 58 |
| Filas de Gold que cambiarían | 208 |
| Filas de Gold que quedarían con costo negativo | 35 |

**Conclusión.** Ningún evento trae consumo negativo y están repartidos en casi todo el dataset: no hay un servicio ni un período que los explique como créditos, y los créditos ya existen en facturación. La regla es de negocio y reversible: el registro original queda en quarantine.

### E11. Anomalías sin mirar el futuro

**Decisión.** El score de D-11 usa toda la historia de cada organización y servicio, incluidos los días posteriores al que se evalúa.

**Hipótesis.** Un score que solo mira los días anteriores, que es lo que vería FinOps en producción, marca casi lo mismo.

**Ejecución.** Para cada día con al menos 14 días de historia anterior se recalcula el z robusto solo con esos días, y se compara con el mart.

**Evidencia** (`exp_e11_anomalias_sin_futuro.csv`). De los 63 días marcados, 37 tienen al menos 14 días de historia anterior de esa organización y servicio; los otros 26 no, y sin mirar el futuro no se podrían evaluar. Sobre los 7.382 días evaluables, la historia completa marca 37 y la historia anterior 48; coinciden 33, el 89,2% de los que marca el mart.

**Conclusión.** El resultado no depende de mirar el futuro, pero en producción el score con historia anterior marca algunos días más (la línea base es más corta y más sensible) y no puede evaluar los días que todavía no tienen 14 días de historia. Queda como próximo paso calcular el score con historia anterior en la capa batch diaria y recalibrar el umbral.

## 6. Gobierno, pruebas y reproducibilidad

- **Gobierno:** controles, diccionario de datos de todos los marts y tablas, linaje de fuente a consulta, responsabilidades, acceso y observabilidad, en [`gobierno.md`](gobierno.md).
- **Configuración externa:** `config/settings.toml`, con rutas, umbrales de calidad y anomalías, ventana del top-N, precio por millón de tokens, conexión y concurrencia de Cassandra. Las credenciales irían en `.env`, que no se versiona.
- **Manejo de errores:** filas que no parsean o no cumplen una regla van a quarantine con su motivo; si un control de conteo, reconciliación o carga falla, el paso termina con código de error, el registro de la corrida lo muestra como `"ok": false` y el CI queda en rojo. Si Cassandra no responde, el pipeline lo avisa y corre igual hasta Gold.
- **Tests (66: 56 unitarios y 10 de integración):**
  - reglas de calidad, facturación, casting, tardíos y Landing (los 10 de la entrega 2);
  - cada mart nuevo sobre datos chicos armados a mano: ranking y ventana del top-N, revenue con quarantine, Silver de tickets, calendario de tickets, GenAI y anomalías con un pico conocido (`test_gold_marts.py`);
  - el contrato del modelo de Cassandra: cada consulta contra `schema.cql` (`test_serving_model.py`);
  - el escritor de Cassandra con una sesión falsa: tandas, errores, particiones vacías, cierre de la conexión (`test_serving_writer.py`);
  - integración: el pipeline completo sobre 20 de los 120 archivos de eventos, todos los controles, ningún evento perdido, cada consulta de Cassandra contra el lake y la recarga sin cambios (`test_integration.py`).
- **CI** (`.github/workflows/ci.yml`, D-20): en cada push a `main` o `final-mvp`, y a pedido desde la pestaña Actions. El job `tests` corre los unitarios; el job `pipeline`, con Cassandra 5.0 como servicio, corre la integración, el pipeline, los experimentos y la idempotencia, publica la salida de las consultas en el resumen de la corrida y commitea `evidence/final/`.
- **Reproducibilidad local:** `make setup`, `make cassandra` (Docker) y `make pipeline`; `make ci` corre lo mismo que el workflow. En Colab, el notebook `02_pipeline_entrega2.ipynb` corre el pipeline sin serving.

## 7. Limitaciones y próximos pasos

| Limitación | Impacto | Próximo paso |
|---|---|---|
| Colab no tiene Cassandra | La demo completa es local o en Actions | AstraDB o un Cassandra administrado; solo cambia la conexión (D-09) |
| Sin conector de Spark para Cassandra en Spark 4 | La carga usa el driver de Python desde los executors | Reemplazar `make_writer` por el conector cuando exista (D-18) |
| El reemplazo por partición deja tombstones | La consulta 2 puede leer tombstones hasta la compactación (E8) | Si las recargas fueran frecuentes, `gc_grace_seconds` más bajo en esas tablas o escribir solo las fechas que cambian |
| El score de anomalías usa toda la historia | En producción solo hay pasado (E11) | Calcular el score con historia anterior en la capa batch diaria |
| Sin etiquetas de anomalía | No se mide precisión; el umbral es un parámetro | Revisión de los días marcados con FinOps |
| Estado del streaming en corridas cortas | La deduplicación no llega a vencer estado (E1) | Streaming continuo con `processingTime`, RocksDB y alertas sobre sus métricas |
| Cassandra sin autenticación | Solo escucha en `127.0.0.1` | `PasswordAuthenticator` con un usuario de solo lectura para consumo |
| Quarantine en archivos chicos | 58 archivos de 4,5 KB (E4) | Compactación periódica |
