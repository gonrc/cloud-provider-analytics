# Registro de decisiones

Cada decisión tiene estado, contexto, alternativas y consecuencias. Las evidencias citadas están en `evidence/01_exploracion/` y `notebooks/01_exploracion_landing.ipynb` (entrega 1), `evidence/02_entrega/` (entrega 2) y `evidence/final/` (entrega final, generada por el CI).

| ID | Decisión | Estado | Fecha |
|---|---|---|---|
| D-01 | Patrón Lambda | Tomada | 28/09/2026 |
| D-02 | PySpark 4.0.4, Java 17 local y Java 21 en Colab | Tomada | 04/10/2026 |
| D-03 | Landing inmutable con manifiesto SHA-256 | Tomada | 28/09/2026 |
| D-04 | Esquemas explícitos y cast con fallback | Tomada | 28/09/2026 |
| D-05 | Micro-lotes de 10 archivos | Tomada | 28/09/2026 |
| D-06 | Watermark sobre `ingest_ts`; los tardíos no se descartan | Tomada | 28/09/2026 |
| D-07 | Particionado por zona | Tomada | 04/10/2026 |
| D-08 | Parquet sin Delta Lake | Tomada | 04/10/2026 |
| D-09 | Serving en Cassandra local (binario, Docker o CI) | Tomada, ampliada | 15/11/2026 · 06/12/2026 |
| D-10 | Facturación: tipo de cambio en USD, subtotales negativos y revenue | Tomada | 04/10/2026 |
| D-11 | Anomalías de costo: z robusto sobre log del costo diario, por organización y servicio | Tomada | 15/11/2026 |
| D-12 | Costo estimado de GenAI | Tomada | 04/10/2026 |
| D-13 | foreachBatch idempotente: una partición por micro-lote | Tomada | 15/11/2026 |
| D-14 | Cassandra: una tabla por consulta, y la respuesta sale de Cassandra tal cual | Revisada | 15/11/2026 · 06/12/2026 |
| D-15 | Capa speed: cada micro-lote recalcula las fechas que tocó | Tomada | 15/11/2026 |
| D-16 | La regla `costo_negativo` es una regla de negocio | Tomada | 06/12/2026 |
| D-17 | Top-N precalculado en Spark: ventana móvil y ranking por fecha de corte | Tomada | 06/12/2026 |
| D-18 | Carga a Cassandra desde los executors y reemplazo por partición | Tomada | 06/12/2026 |
| D-19 | Soporte: tickets por severidad y día, con calendario completo | Tomada | 06/12/2026 |
| D-20 | GitHub Actions como demo remota reproducible | Tomada | 06/12/2026 |

---

## D-01 · Patrón Lambda

Contexto. Los maestros, la facturación, las encuestas y los tickets cambian una vez por día o por mes. Los eventos de uso llegan de forma continua y FinOps necesita el costo del día.

Decisión. Capa batch para todo lo que no son eventos y para el recálculo diario de los marts. Capa speed con Structured Streaming solo para `usage_events_stream`.

Alternativas. Kappa: obliga a tratar como stream una facturación mensual de 240 filas y, con eventos desordenados (D-06), recalcular por fecha exige re-stream completo o un watermark que cubra todo el período. Híbrido: no resuelve nada que Lambda no resuelva acá, y suma complejidad.

Consecuencias. Hay dos caminos de código. Se mitiga con funciones de transformación compartidas entre el batch y el `foreachBatch` del streaming.

## D-02 · PySpark 4.0.4, Java 17 local y Java 21 en Colab

Contexto. La consigna pide que corra en Colab o en un entorno equivalente validado. La imagen de Colab a octubre de 2026 trae Ubuntu 24.04, Python 3.13, Java 21 y PySpark 4.0.4 ya instalado (según el repositorio público `googlecolab/backend-info`). Spark 4.0 corre sobre Java 17 o 21 y Python 3.9 a 3.13.

La primera versión de esta decisión (28/09) fijaba PySpark 3.5.9 suponiendo que Colab traía Java 11. Ya no es así: Spark 3.5 soporta Java 8, 11 y 17 y Python hasta 3.11, así que en el Colab actual quedaba fuera de lo soportado.

Decisión. PySpark 4.0.4 fijado en `requirements.txt`, la misma versión que trae Colab. En local, Java 17 de Homebrew en `JAVA_HOME`. En Colab no hay que instalar nada.

Consecuencias.

- Spark 4 trae el modo ANSI activado: un cast inválido corta el job con error en vez de devolver nulo. `cast_with_fallback` usa `try_cast` por eso (D-04).
- `dropDuplicatesWithinWatermark`, que hace falta para D-06, sigue disponible.
- El conector de Spark para Cassandra no tiene versión publicada para Spark 4 (la última es la 3.5.1). La carga a Cassandra va con el driver de Python (D-09).

## D-03 · Landing inmutable con manifiesto SHA-256

Contexto. La consigna prohíbe modificar Landing, pero no dice cómo detectar si alguien lo hizo.

Decisión. `make landing` extrae solo `datalake/landing/` del zip, deja los archivos en solo lectura y los compara contra `data/landing_manifest.csv`. Si hay una diferencia, termina con error.

Consecuencias. Landing se puede borrar y regenerar con un comando. El manifiesto se versiona en el repo y es la referencia.

## D-04 · Esquemas explícitos y cast con fallback

Contexto. `value` llega como número en unos eventos y como texto en otros. `tags_json` escapa las comillas duplicándolas.

Decisión. Ninguna lectura usa `inferSchema`. `value` se lee como texto y se castea con `cast_with_fallback`, que usa `try_cast`, conserva el original en `value_raw` y marca los fallos. Los CSV se leen con `escape='"'`. Todos los esquemas llevan `_corrupt_record`.

Evidencia. Declarar `value` como double marca como corruptas 1.309 filas y deja 2.186 nulos donde hay 877. Sin `escape='"'`, 211 de 400 filas de `resources` quedan corruptas.

## D-05 · Micro-lotes de 10 archivos

Contexto. Hay 120 archivos de 360 eventos.

Decisión. `maxFilesPerTrigger = 10`: 12 micro-lotes de 3.600 eventos.

Alternativas. 1 archivo por lote: 120 lotes, más archivos de salida y más overhead por lote. Sin límite: un solo lote, que no ejercita el streaming.

Consecuencias. Se ajusta con el volumen real. Está en `config/settings.toml`.

## D-06 · Watermark sobre `ingest_ts`; los tardíos no se descartan

Contexto. Cada archivo de eventos trae eventos de los 60 días del período, así que los eventos no llegan en orden de fecha.

Evidencia (prueba con Structured Streaming, notebook 01):

| Configuración | Filas escritas de 43.200 | Descartadas |
|---|---|---|
| `withWatermark("timestamp", "1 hour")` + dedupe | 7.228 | 35.972 |
| `withWatermark("timestamp", "60 days")` + dedupe | 43.200 | 0, con las 43.200 claves en estado |
| `withWatermark("ingest_ts", "1 hour")` + dedupe | 43.200 | 0 |
| Lo mismo, re-ejecutado con el mismo checkpoint | 0 nuevas | 0 |

Decisión. La deduplicación en streaming usa `dropDuplicatesWithinWatermark(["event_id"])` con el watermark sobre `ingest_ts` y un retraso de una hora. Cubre el duplicado típico, que es el mismo archivo entregado dos veces, con estado acotado. Ningún evento se descarta por su fecha: el `foreachBatch` recalcula en Silver y Gold los días que tocó cada lote. Se marca como tardío el evento cuya fecha es más de una hora anterior a la máxima vista, para medirlo.

Alternativas. Watermark de 60 días sobre la fecha del evento: no pierde datos, pero el estado guarda todo el período, y el número sale de este dataset y no de una regla de negocio. Watermark corto sobre la fecha del evento: pierde el 83%.

Consecuencias. Un duplicado que llegue con más de una hora de diferencia pasa la capa speed; lo descarta la regla de unicidad de `event_id` en Silver. Con datos desordenados, cada lote toca casi todas las fechas y el recálculo por lote es casi completo. Con datos reales, que llegan mayormente en orden, tocaría uno o dos días.

## D-07 · Particionado por zona

Evidencia (notebook 01). Escribir Bronze de eventos particionado por fecha del evento deja 3.600 archivos de 12 eventos (5,6 KB cada uno). Por fecha de ingesta deja 60 archivos de 720 eventos. Son cifras de una máquina de 8 núcleos: cada tarea escribe un archivo por carpeta y la cantidad de tareas por micro-lote depende de los núcleos. En Colab, con 2 núcleos, quedan 1.440 archivos contra 24. La proporción, 60 a 1, no cambia.

Decisión.

| Tabla | Partición |
|---|---|
| Bronze `usage_events` | `ingest_date` |
| Silver `usage_events` | `event_date` |
| Gold diarios | fecha del grano |
| `billing_monthly` | `month` |
| Bronze del resto de los maestros y fuentes batch | `ingest_date`: una foto completa por carga diaria |
| Silver del resto de los maestros y fuentes batch | sin partición: la versión vigente, entre 80 y 1.500 filas |

`spark.sql.shuffle.partitions = 8` y `repartition` por la columna de partición antes de escribir Silver y Gold.

La primera versión (28/09) dejaba los maestros sin partición por su tamaño. Se corrigió porque la consigna pide ingestarlos a Parquet particionado (6.2), y la foto diaria además permite reprocesar un día pisando solo su partición y reconstruir la historia si una consulta necesita SCD.

Consecuencias. Con más volumen conviene sumar `service` como segunda partición en Silver de eventos.

## D-08 · Parquet sin Delta Lake

Contexto. Delta Lake es una capa sobre Parquet: los datos siguen en archivos Parquet y un log de transacciones agrega `MERGE` (upsert por clave), transacciones y versiones. Con `MERGE`, un reproceso no puede duplicar filas.

Decisión. Parquet puro en todas las zonas.

Por qué.

- La consigna pide Parquet como almacenamiento intermedio (2.2 y 4.2) y no menciona Delta.
- Delta solo se nombró en clase como formato avanzado; no se vio, y el docente pidió no sumar tecnologías que no se dieron.
- La idempotencia no necesita `MERGE` en este diseño: checkpoints del streaming, claves naturales, sobrescritura dinámica de particiones (`partitionOverwriteMode=dynamic`) y upserts en Cassandra, que escribe por clave primaria. Cada reproceso recalcula particiones completas, así que pisar la partición alcanza.
- Suma una dependencia (`delta-spark`) que habría que instalar en Colab.

## D-09 · Serving en Cassandra local

Opciones (entrega 1). AstraDB en plan gratuito: funciona desde Colab sin instalar nada, depende de la red y de credenciales. Cassandra local: no depende de la red, no corre en Colab.

Decisión (15/11/2026). Cassandra 5.0.9 local, con el binario oficial de Apache sobre el mismo Java 17 del proyecto. No necesita cuentas ni credenciales, la demo no depende de la red y cualquiera la levanta con tres comandos (README, Quickstart). Docker es una alternativa equivalente (`cassandra:5.0`).

Consecuencias. En Colab el pipeline corre con `--sin-serving` hasta Gold. Si la cátedra pidiera AstraDB, solo cambia la conexión en `serving.py`: el modelo de tablas y las consultas son CQL estándar.

Ampliación (06/12/2026). Se suma `docker-compose.yml` (`make cassandra`) para quien no quiera bajar el binario, y la demo remota pasa a ser el workflow de GitHub Actions, que levanta Cassandra 5.0 en un contenedor y corre todo en una máquina limpia (D-20). La carga ya no pasa por el driver de Spark: corre en los executors (D-18).

## D-10 · Facturación: tipo de cambio en USD, subtotales negativos y revenue

Evidencia: notebook 01, sección 11, y `evidence/01_exploracion/revenue_escenarios.csv`.

Tipo de cambio en USD. Las 160 facturas en USD traen `exchange_rate_to_usd` entre 0,85 y 1,12. Un dólar vale un dólar, así que en Silver el tipo de cambio de USD se fija en 1, el original queda en `exchange_rate_to_usd_raw` y un flag marca la fila. Con todas las facturas, el total cambia en 108 USD.

Subtotales negativos. Hay 13. En las 240 facturas el impuesto es el 21% del subtotal en valor absoluto, y en estas 13 es positivo. Una nota de crédito tendría el impuesto en negativo, y los créditos ya tienen su propia columna. Se toman como error: van a quarantine con su regla y no entran al revenue.

Revenue. (subtotal − créditos + impuestos) × tipo de cambio, con `credits` nulo tomado como 0. Total con las dos reglas: 172.252,22 USD sobre 227 facturas.

Lo que nos llama la atención. 50 de las 80 organizaciones cambian de moneda entre un mes y otro, y los montos en ARS son del mismo orden que en USD (mediana de 816 pesos contra 655 dólares). Al convertir, cada factura en pesos queda en uno o dos dólares, y el revenue de esas organizaciones salta de un mes a otro por la moneda y no por el consumo. Se aplica la conversión como viene, porque la consigna pide revenue normalizado a USD, y el mart conserva la moneda original y el tipo de cambio para poder revisarlo.

## D-11 · Anomalías de costo: z robusto sobre log del costo diario, por organización y servicio

Evidencia de la entrega 1 (notebook 01). A nivel evento, z robusto (MAD) mayor a 3,5 sobre el costo marca 12.448 eventos (29%). El mismo criterio sobre `log(1 + costo)` marca 52. Costo mayor a 5 veces el p99 del servicio marca 75. Criterio preliminar de entonces: z robusto sobre el logaritmo, por servicio.

Decisión (15/11/2026). El score se calcula en Gold, al grano del mart (organización, día y servicio), porque es la pregunta de FinOps: si una organización gastó en un servicio fuera de lo que suele gastar. Por eso la línea base es la historia de la misma organización y servicio, no la del servicio entre todas las organizaciones. Umbral 3,5 sobre el logaritmo y al menos 14 días de historia (`config/settings.toml`, sección `anomaly`).

Evidencia (experimento E3, `evidence/02_entrega/exp_e3_umbral_anomalias.csv`). Con 3,5 se marcan 63 de 11.050 días (0,57%) en 38 organizaciones. Bajar a 3 suma 20 días; subir a 4 saca 16. La línea base por servicio entre organizaciones marca 59, y 46 coinciden con la elegida: los dos criterios ven casi lo mismo, pero la línea base propia no castiga a una organización grande por ser grande.

Consecuencias. No hay etiquetas de anomalía en el dataset, así que no se puede medir precisión. El umbral queda como parámetro y la lista de los 10 días con mayor score está en `evidence/02_entrega/anomalias_top10.csv` para revisión.

## D-12 · Costo estimado de GenAI

Contexto. La consulta 5 pide tokens de GenAI y "costo estimado" por día, sin decir de dónde sale el costo. El `cost_usd_increment` de cada evento corresponde a su métrica (requests, horas de CPU o almacenamiento) y no a los tokens: dividido por los tokens va de 0 a 3,23 USD por token, y en total da 8.746 USD por millón de tokens. Los eventos no traen precio por token ni separan tokens de entrada y salida.

Decisión. `genai_tokens_by_org_date` publica los dos costos:

- `cost_usd`: suma de `cost_usd_increment` de los eventos de genai del día. Es el costo que registró la plataforma para el servicio.
- `estimated_token_cost_usd`: tokens × `genai.price_usd_per_million_tokens` de `config/settings.toml`, hoy 2 USD por millón.

Precio de referencia. Precios por millón de tokens de entrada y de salida a octubre de 2026, de modelos de gama media (ni los más caros ni los más baratos de cada proveedor):

| Modelo | Entrada | Salida | Mezcla 3:1 |
|---|---|---|---|
| Gemini 3.8 Flash (precio vigente hasta el 31/12/2026) | 0,75 | 3,75 | 1,50 |
| GPT-5.4 mini | 0,75 | 4,50 | 1,69 |
| Claude Haiku 4.5 | 1,00 | 5,00 | 2,00 |
| Claude Sonnet 5.5 | 2,00 | 10,00 | 4,00 |

La mezcla supone 3 tokens de entrada por cada uno de salida, que es lo habitual en chat y búsqueda sobre documentos. Se toman 2 USD por millón, el valor de un modelo de gama media. Con los 2.545.481 tokens del dataset da 5,09 USD, contra 22.263,35 USD de `cost_usd_increment` en los mismos eventos.

Consecuencias. El precio es un supuesto y se cambia en la configuración sin tocar código. Las dos columnas responden la consulta 5 con cualquiera de las dos lecturas de "costo estimado".

## D-13 · foreachBatch idempotente: una partición por micro-lote

Contexto. Con foreachBatch, Spark garantiza que cada lote se procesa al menos una vez: si falla después de escribir y antes de confirmar en el checkpoint (hay `offsets/N` sin `commits/N`), repite el lote N con los mismos datos. Un append simple lo duplicaría.

Decisión. Bronze de eventos se escribe particionado por `ingest_date` y `batch_id`, con overwrite dinámico. Repetir el lote N pisa su propia partición. Silver, Gold y quarantine también se escriben con overwrite dinámico de las particiones afectadas, y Cassandra hace upsert por clave primaria.

Evidencia (`evidence/02_entrega/idempotencia.csv`). Re-ejecutar el pipeline con el mismo checkpoint no procesa lotes nuevos y deja todos los conteos iguales. Borrar el checkpoint, que en clase se marca como causa de duplicados, vuelve a procesar los 12 lotes: como caen en las mismas particiones `batch_id`, Bronze tampoco se duplica. Si el reproceso cayera otro día, Bronze tendría dos copias y la regla de unicidad de Silver las separa (experimento E1).

## D-14 · Cassandra: una tabla por consulta, y la respuesta sale de Cassandra tal cual

Estado. Tomada el 15/11/2026; revisada el 06/12/2026 a partir de la devolución de la entrega 2.

Contexto. En Cassandra solo se puede filtrar por la clave de partición y, en orden, por las columnas de clustering. La versión de la entrega 2 tenía dos tablas, y la consulta 2 (top-N de servicios en 14 días) necesitaba un `IN` sobre los seis servicios, un `GROUP BY` y ordenar en el cliente, porque CQL no ordena por un agregado. La devolución lo marcó: el top-N no estaba resuelto por un modelo query-first dedicado, y Cassandra tiene que ser un producto del diseño de consultas y no un lugar al que se manda un DataFrame para terminar el trabajo en el cliente.

Decisión. Las consultas se escriben una sola vez, en `src/cpa/queries.py`, y cada tabla sale de su consulta: la clave de partición es lo que la consulta fija por igualdad y el clustering es el orden en que tiene que salir la respuesta. Todo lo que no es leer (sumas, ventanas móviles, rankings, scores) lo calcula Spark en Gold. Reglas, verificadas por `tests/test_serving_model.py` contra `cql/schema.cql`:

- cada consulta fija toda la clave de partición por igualdad: lee una sola partición;
- el resto de las restricciones es un prefijo del clustering, con a lo sumo un rango al final;
- ninguna usa `ALLOW FILTERING`, `IN`, `GROUP BY`, `ORDER BY` ni agregados;
- cada tabla tiene su consulta y su carga, y `cql/queries.cql` se genera desde el código, así que no se separa de lo que corre el pipeline.

| Consulta | Usuario | Tabla | Clave | Lo que hace Cassandra |
|---|---|---|---|---|
| 1. Costos y requests diarios en un rango | FinOps | `org_daily_usage_by_service` | `((org_id), usage_date DESC, service)` | Un tramo contiguo de una partición |
| 2. Top-N servicios por costo en 14 días | FinOps | `org_top_services_14d` | `((org_id), as_of_date DESC, cost_rank)` | Las primeras N filas de una fecha de corte (D-17) |
| 3. Tickets críticos y tasa de SLA por día | Soporte | `support_daily_tickets` | `((severity), ticket_date DESC)` | Un tramo de 30 días de una partición (D-19) |
| 4. Revenue mensual en USD | FinOps | `revenue_by_org_month` | `((org_id), month DESC)` | Una partición entera, un mes por fila |
| 5. Tokens de GenAI y costo estimado por día | Producto | `genai_tokens_by_org_date` | `((org_id), usage_date DESC)` | Un tramo contiguo de una partición |
| Analítica: anomalías de un día | FinOps | `cost_anomalies_by_date` | `((usage_date), anomaly_score DESC, org_id, service)` | Una partición, de la más anómala a la menos |

Alternativas.

- Mantener `org_service_daily_cost` y ordenar al leer: funciona con seis servicios, pero el trabajo queda en el cliente, el `IN` tiene que listar los servicios y Cassandra lee cada día de cada servicio (E8).
- Vistas materializadas de Cassandra: son experimentales desde la 4.0 y no resuelven un ranking por un agregado.
- Índices SAI de Cassandra 5: sirven para filtrar por una columna que no es clave, no para sumar ni rankear.

Evidencia. E7: las seis consultas devuelven, tal cual salen de Cassandra y en el mismo orden, lo que se calcula desde Silver sin pasar por los marts, y Cassandra lee exactamente las filas que devuelve. E8: para el top-3 de la organización de ejemplo, la tabla de la entrega 2 lee 68 filas y devuelve 6 sumas que el cliente ordena; la nueva lee 3 filas (y un tombstone) y las devuelve en orden, con el mismo resultado.

Consecuencias. Hay datos repetidos entre tablas (la consulta 5 repite parte de la 1): es el costo normal de desnormalizar en Cassandra. Lo controlan el conteo por tabla de cada carga y E7. Las particiones crecen con la historia: con la retención de Gold (25 meses) la más grande queda en unas 4.500 filas, lejos del límite práctico; con más historia se agrega el mes o el año a la clave de partición.

## D-15 · Capa speed: cada micro-lote recalcula las fechas que tocó

Contexto. Como cada archivo trae eventos de los 60 días (D-06), una agregación en streaming por fecha de evento pierde casi todo. El experimento E2 lo mide con el patrón de clase (watermark sobre `timestamp`, ventana de un día y modo append): con 1 hora se pierde el 83,6% de los eventos y con 7 días el 85,6%, porque las ventanas de la última semana nunca se cierran y no se emiten.

Decisión. El foreachBatch escribe Bronze y recalcula Silver y Gold solo para las fechas de evento que trajo el lote, y hace upsert de esas fechas en Cassandra. La capa batch vuelve a calcular todo al final y deja la cifra definitiva.

Costo medido (`evidence/02_entrega/streaming_lotes.csv`). Con estos datos cada lote toca las 60 fechas, así que cada recálculo es completo: entre 10 y 22 segundos por lote con serving, 12 lotes, unos 3 minutos en total (177 segundos en la corrida de la evidencia). Con datos que llegan mayormente en orden, cada lote tocaría uno o dos días.

## D-16 · La regla `costo_negativo` es una regla de negocio

Contexto. Silver manda a quarantine los eventos con `cost_usd_increment` menor a -0,01 (regla de la sección 7.5 del diseño). Son 211 de 43.200. La devolución de la entrega 2 pidió defender esa exclusión como regla de negocio y no como un filtro técnico.

Evidencia (E10, `evidence/final/exp_e10_regla_costo_negativo.csv`).

- Los 211 suman -917,60 USD, el 0,62% del costo válido. Van de -154,46 a -0,01 USD, con mediana -1,29.
- 207 traen consumo positivo en `value` y 4 no traen `value`. Ninguno trae consumo negativo: son, por ejemplo, 3,49 horas de CPU que "cuestan" -0,37 USD.
- Están repartidos en 67 organizaciones, los 6 servicios, las 3 métricas, las dos versiones de esquema y 58 de los 60 días. No hay un servicio, una región ni un período que los explique.
- Si se sumaran, cambiarían 208 filas de Gold (organización × día × servicio) y 35 quedarían con costo diario negativo.

Decisión. Un evento de uso registra consumo, y el consumo no puede tener costo negativo. Los créditos y las devoluciones existen, pero viven en facturación (`credits` en `billing_monthly`), no en los eventos. Por eso la regla es de negocio: un costo menor a -0,01 en un evento de uso es un error de la fuente. Entre -0,01 y 0 se acepta como redondeo y se marca (`dq_cost_rounding`).

Alternativas.

- Sumarlos como créditos: deja 35 días con costo negativo y mezcla dos conceptos que la fuente separa.
- Tomar el valor absoluto, como si fuera un error de signo: las magnitudes no lo apoyan (en genai la mediana de los negativos es 9,91 USD en valor absoluto contra 2,08 de los positivos) y sería inventar un dato.
- Ponerlos en cero: pierde la evidencia y deja un evento con consumo y sin costo.

Consecuencias. La decisión es reversible: cada evento está en quarantine con su registro original completo, la regla y el `run_id`. Si FinOps confirmara que son créditos, se cambia el umbral en `config/settings.toml` y se reprocesa desde Landing.

## D-17 · Top-N precalculado en Spark: ventana móvil y ranking por fecha de corte

Contexto. La consulta 2 pide el top-N de servicios por costo acumulado en los últimos 14 días de una organización. CQL no puede ordenar por un agregado, así que el ranking no puede calcularlo Cassandra.

Decisión. Gold `org_top_services_14d` tiene, para cada organización y cada fecha de corte del calendario, el costo de cada servicio en la ventana `(as_of_date − 14, as_of_date]`, su puesto (`cost_rank`) y su participación en el costo de la organización. Se calcula con un join del mart diario contra el calendario de fechas de corte, que es chico y va por broadcast: cada fila diaria aparece en las 14 ventanas que la contienen. Un `row_number()` por organización y fecha, ordenado por costo, da el puesto; el empate se resuelve por nombre de servicio para que el ranking sea determinístico. En Cassandra, el clustering por `cost_rank` hace que `LIMIT N` devuelva el top-N ya ordenado. Las primeras 13 fechas no tienen la ventana completa y lo dicen (`window_complete`).

Alternativas.

- Calcular solo la última fecha: menos filas, pero no responde "¿cuál era el top-3 al 15 de agosto?" y obliga a recalcular todo cada día igual.
- Ventana con `rangeBetween` sobre el número de día: no emite fechas de corte en las que el servicio no tuvo uso ese día, aunque sí lo haya tenido dentro de la ventana. El join contra el calendario sí.

Consecuencias. 15.599 filas para 80 organizaciones y 60 fechas de corte, unas 195 por organización. Al supuesto de escala del diseño (10.000 organizaciones) serían unos 12 millones de filas por año, que Spark calcula sin problema y Cassandra guarda en particiones de unas 1.200 filas por organización y año. El tamaño de la ventana está en `config/settings.toml`; cada fila registra la ventana con la que se calculó.

## D-18 · Carga a Cassandra desde los executors y reemplazo por partición

Contexto. En la entrega 2, `serving.py` leía el mart en el driver de Spark con `toPandas()` y escribía desde ahí. Con 11.050 filas funciona, pero la devolución señaló que no es el camino que escala y que le resta pureza al camino de Spark a Cassandra. El conector de Spark para Cassandra sigue sin versión para Spark 4 (D-02).

Decisión. La carga corre en los executors. Spark reparte el mart por la clave de partición de Cassandra (cada partición de Cassandra queda en una sola tarea), y cada tarea, con `mapPartitions`, abre su sesión con el driver de Python de Cassandra, prepara la sentencia una vez y escribe en tandas de 2.000 filas con 64 escrituras en vuelo. Al driver de Spark solo vuelve un resumen por tarea: filas escritas, errores y el primer error. Ninguna fila pasa por pandas ni por el driver. Es el mismo patrón que usa el conector de Spark para Cassandra; cuando haya una versión para Spark 4, se reemplaza `make_writer` por `df.write.format("org.apache.spark.sql.cassandra")` sin tocar el modelo.

Las tablas cuyo clustering es un valor calculado (`cost_rank`, `anomaly_score`) no pueden cargarse solo con upsert: si el ranking cambia, la fila vieja queda al lado de la nueva. Se reemplazan por partición lógica: un `DELETE` de cada `(org_id, as_of_date)` o de cada fecha, y después los `INSERT`. Los dos llevan el timestamp de escritura fijado por la carga: `USING TIMESTAMP t` en el borrado y `t + 1` en las filas nuevas. Así el borrado tapa todo lo cargado antes y nunca una fila de esta carga, sin depender del orden en que terminen las tareas ni del reloj de cada executor.

Alternativas.

- `toPandas()` en el driver (entrega 2): todo el mart en la memoria de una sola máquina; no escala.
- `foreachPartition` con acumuladores: equivalente; `mapPartitions` deja el resumen de cada tarea sin estado compartido.
- `TRUNCATE` y recargar: deja la tabla vacía mientras carga y borra también lo que no cambió.
- TTL en las filas: si un día el pipeline no corre, la tabla se vacía sola.

Evidencia. E9 compara los dos caminos de carga: con el mart diario, 11.050 filas por el driver y una sola tarea escribiendo contra ninguna fila por el driver y 8 tareas, en un tiempo parecido (unos 2 segundos) a este tamaño. En el pipeline, las seis cargas suman 28.658 filas, 0 errores y 0 filas por el driver. El test `test_recargar_cassandra_no_cambia_nada` recarga las seis tablas y verifica que no cambia ningún conteo, y E6 lo repite con el pipeline completo.

Consecuencias. Cada recarga deja un range tombstone por partición lógica reemplazada: 4.796 en el top-N y 60 en anomalías en la corrida del CI. Cassandra los purga al compactar, después de `gc_grace_seconds` (10 días por defecto); E8 mide cuántos lee la consulta 2. Los workers de Python necesitan poder importar `cpa`: `get_spark` lo fija con `spark.executorEnv.PYTHONPATH`.

## D-19 · Soporte: tickets por severidad y día, con calendario completo

Contexto. La consulta 3 pide la evolución diaria de los tickets críticos y la tasa de incumplimiento de SLA de los últimos 30 días. Son 1.000 tickets en 115 días: unos 9 por día y 56 críticos en total, repartidos en 80 organizaciones (unos 12 por organización en cuatro meses).

Decisión. Gold tiene dos marts. `tickets_by_org_date` (organización × día × severidad) guarda sumas y no promedios, para que cualquier agregado de más arriba se calcule bien. `tickets_daily_by_severity` agrega por severidad y día, con todos los días del calendario aunque no haya tickets (la serie no saltea días) y la severidad `all` con el total del día. En Cassandra, `support_daily_tickets` tiene la severidad como partición y el día como clustering: la consulta 3 es un tramo de 30 filas de la partición `critical`. Un ticket sin `resolved_at` está abierto (supuesto 10.1 del diseño) y el CSAT fuera de 1 a 5 pasa a nulo con un flag.

Alternativas.

- Partición por organización: con 12 tickets por organización en cuatro meses, la serie diaria de una organización está casi vacía y no muestra una evolución.
- Partición por severidad y mes: los últimos 30 días cruzan dos meses y la consulta necesitaría un `IN` sobre dos particiones.
- Partición por día: 30 particiones para una consulta de 30 días.

Consecuencias. Hay solo cinco particiones y cada una crece una fila por día (unas 760 con 25 meses de retención). Es un agregado chico y de pocas lecturas, así que no hay riesgo de partición caliente; con más volumen se agregaría el año a la clave de partición.

## D-20 · GitHub Actions como demo remota reproducible

Contexto. La consigna pide que la final permita una demostración remota reproducible. Cassandra no corre en Colab, y depender de la máquina de un integrante para la demo es un riesgo (sección 10.2 del diseño).

Decisión. `.github/workflows/ci.yml` corre en cada push a `main` o `final-mvp` y a pedido:

1. Tests unitarios, con Java 17 y Python 3.11.
2. En una máquina limpia, con Cassandra 5.0 en un contenedor: el test de integración sobre una muestra, el pipeline completo de Landing a Cassandra con las seis consultas, los experimentos y la prueba de idempotencia.
3. La salida de las consultas y de los experimentos queda en el resumen de la corrida y como artefacto. En `final-mvp` el workflow además commitea `evidence/final/`, así que la evidencia del repositorio la genera el CI y no la máquina de un integrante.

Alternativas. AstraDB desde Colab: depende de credenciales y de la red el día de la demo. Instalar Cassandra dentro de Colab: posible, pero frágil (Colab trae Java 21 y Cassandra 5.0 necesita 11 o 17). Solo local: no es remoto.

Consecuencias. Cualquiera con acceso al repositorio puede volver a correr la demo desde la pestaña Actions. Colab sigue sirviendo para correr el pipeline sin serving y mirar los marts.
