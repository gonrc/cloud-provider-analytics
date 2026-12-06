# Gobierno, calidad y linaje · entrega final

Controles, metadatos, diccionario de datos, linaje, responsabilidades, acceso y observabilidad del pipeline tal como está implementado el 06/12/2026 (rama `final-mvp`). Reemplaza la versión preliminar de la entrega 2.

## Controles

| Control | Dónde | Qué hace si falla |
|---|---|---|
| Landing intacta | `landing.verify`, al inicio de `make pipeline` | Compara cada archivo contra el SHA-256 de `data/landing_manifest.csv`; si algo cambió, el pipeline no sigue |
| Filas que no parsean | Bronze batch y foreachBatch del streaming | La fila va a quarantine con la regla `parse_error` y el texto original |
| Clave duplicada en la carga | Bronze batch | Se queda la primera fila; la otra va a quarantine (`clave_duplicada`) |
| `event_id` nulo o repetido | Silver | Quarantine (`event_id_nulo`, `event_id_duplicado`) |
| `cost_usd_increment` menor a -0,01 | Silver | Quarantine (`costo_negativo`), regla de negocio D-16: un evento de uso no puede tener costo negativo; los créditos van en facturación. Entre -0,01 y 0 se acepta como redondeo y se marca `dq_cost_rounding` |
| `value` no numérico | Silver | Quarantine (`value_no_numerico`); el texto original queda en `value_raw` |
| Recurso inexistente o inconsistente | Silver | Quarantine (`recurso_inexistente`, `recurso_inconsistente`) |
| `unit` faltante con `value` presente | Silver | Se completa desde `metric` y se marca `dq_unit_filled` |
| Subtotal negativo en facturación | Silver | Quarantine (`subtotal_negativo`), D-10 |
| Tipo de cambio de USD distinto de 1 | Silver | Se fija en 1, el original queda en `exchange_rate_to_usd_raw` y se marca `dq_fx_forced` |
| NPS fuera de -100 a 100 | Silver | Pasa a nulo con un flag (`dq_nps_out_of_range`); la fila se conserva |
| Ticket de una organización inexistente | Silver de tickets | Quarantine (`organizacion_inexistente`) |
| Ticket resuelto antes de crearse | Silver de tickets | Quarantine (`resuelto_antes_de_creado`) |
| CSAT fuera de 1 a 5 | Silver de tickets | Pasa a nulo con un flag (`dq_csat_out_of_range`); el original queda en `csat_raw` |
| Conteo por tabla | Cada paso | Filas que entran = filas que siguen + filas en quarantine; queda en el registro de la corrida |
| Reconciliación de costo | Gold diario | El costo de Silver para las fechas recalculadas tiene que coincidir con el de Gold (diferencia menor a 0,01 USD) |
| Reconciliación del top-N | Gold `org_top_services_14d` | La suma de la última ventana coincide con el costo de Gold de esos 14 días, y cada `(org_id, as_of_date, cost_rank)` es único |
| Reconciliación de revenue | Gold `revenue_by_org_month` | El revenue y la cantidad de facturas coinciden con Silver de facturación |
| Reconciliación de tickets | Gold de soporte | Los tickets de Silver = la suma por severidad = la suma de la severidad `all` |
| Reconciliación de tokens | Gold `genai_tokens_by_org_date` | Los tokens coinciden con Silver de eventos |
| Carga sin errores | Serving, en cada executor | Cada tarea devuelve filas escritas y errores; con un error el paso falla y muestra el primero |
| Conteo en Cassandra | Serving | `COUNT(*)` de cada tabla = filas del mart que se cargaron |
| Contrato del modelo de Cassandra | Tests (`test_serving_model.py`) | Cada consulta lee una partición, respeta el orden del clustering y no usa `ALLOW FILTERING`, `IN`, `GROUP BY` ni `ORDER BY` |
| Cassandra contra el lake | Test de integración y E7 | Cada consulta devuelve, en el mismo orden, lo que se calcula desde Silver |

Si un control de conteo o reconciliación falla, el paso termina con código de error y el registro de la corrida lo muestra como `"ok": false`.

## Metadatos

- **Manifiesto de Landing:** `data/landing_manifest.csv`, con los 127 archivos, su tamaño y su SHA-256.
- **Esquemas:** `src/cpa/schemas.py`, uno por fuente, con su clave natural. Ninguna lectura infiere tipos.
- **Registro por corrida:** `evidence/runs/<run_id>_<paso>.json`, con filas por tabla y zona, filas en quarantine por regla y el resultado de cada control.
- **Métricas del streaming:** `evidence/final/streaming_progreso.csv`, con filas por lote, filas en estado, filas descartadas por watermark, duplicados descartados y duración del lote.
- **Configuración:** `config/settings.toml`, con rutas, umbrales y parámetros (incluidos la ventana del top-N, el precio por millón de tokens y la concurrencia de la carga). Ningún valor de negocio queda escrito en el código.
- **Consultas:** `src/cpa/queries.py` es la única definición de las seis consultas; `cql/queries.cql` se genera desde ahí (`make consultas`) y un test verifica que no se separen.

## Diccionario de datos

Columnas técnicas, presentes desde Bronze:

| Columna | Significado |
|---|---|
| `ingest_ts` | Momento en que la fila entró a Bronze. En eventos, es el mismo para todo el micro-lote |
| `ingest_date` | Fecha de `ingest_ts`; partición de Bronze |
| `batch_id` | Micro-lote del streaming que trajo el evento (solo eventos) |
| `source_file` | Archivo de Landing de donde salió la fila |
| `run_id` | Corrida que escribió la fila en esa zona |

**Silver `usage_events`** (partición `event_date`): un evento de uso válido y deduplicado.

| Columna | Tipo | Significado |
|---|---|---|
| `event_id` | string | Clave natural, única en Silver |
| `timestamp`, `event_date` | timestamp, date | Momento del evento (UTC) y su fecha |
| `org_id`, `resource_id`, `service`, `region` | string | Organización, recurso, servicio y región, normalizados en minúsculas |
| `metric`, `value`, `unit` | string, double, string | Métrica (`requests`, `cpu_hours`, `storage_gb_hours`), su valor numérico y su unidad |
| `value_raw` | string | `value` tal como llegó |
| `cost_usd_increment` | double | Costo incremental en USD |
| `schema_version` | int | 1 o 2 |
| `carbon_kg`, `genai_tokens` | double, bigint | Solo en v2; nulos en v1 ("no se midió", no cero) |
| `plan_tier`, `industry` | string | De `customers_orgs` |
| `is_late` | boolean | El evento es anterior en más de 1 hora al máximo visto en los micro-lotes previos |
| `max_ts_previous_batches` | timestamp | Ese máximo, para poder auditar `is_late` |
| `dq_unit_filled`, `dq_cost_rounding` | boolean | Flags de calidad |

**Silver `billing_monthly`** (partición `month`): una factura válida, con el tipo de cambio corregido (D-10).

| Columna | Tipo | Significado |
|---|---|---|
| `invoice_id`, `org_id`, `month` | string, string, date | Factura, organización y mes |
| `subtotal`, `credits`, `taxes`, `currency` | double, string | Importes en la moneda original; `credits` nulo pasa a 0 |
| `exchange_rate_to_usd`, `exchange_rate_to_usd_raw` | double | Tipo de cambio aplicado (1 en USD) y el original |
| `subtotal_usd`, `credits_usd`, `taxes_usd`, `revenue_usd` | double | Importes en USD; revenue = (subtotal − créditos + impuestos) × tipo de cambio |
| `dq_fx_forced`, `dq_credits_filled` | boolean | Flags de calidad |

**Gold `org_daily_usage_by_service`** (partición `usage_date`): grano organización × día × servicio.

| Columna | Tipo | Significado |
|---|---|---|
| `org_id`, `usage_date`, `service` | string, date, string | Grano |
| `daily_cost_usd` | double | Suma de `cost_usd_increment` |
| `requests`, `cpu_hours`, `storage_gb_hours` | double | Suma de `value` por métrica |
| `genai_tokens`, `carbon_kg` | bigint, double | Sumas; nulas si el día solo tiene eventos v1 |
| `events`, `late_events` | bigint | Eventos del día y cuántos llegaron tarde |
| `plan_tier`, `industry` | string | Dimensión de la organización |
| `computed_at` | timestamp | Cuándo se recalculó la fila |

**Gold `cost_anomaly_mart`** (partición `usage_date`): mismo grano, con el score de D-11.

| Columna | Tipo | Significado |
|---|---|---|
| `daily_cost_usd`, `baseline_daily_cost_usd` | double | Costo del día y costo típico de esa organización y servicio (mediana) |
| `anomaly_score` | double | z robusto: 0,6745 × (log(1 + costo) − mediana) / MAD; nulo si hay menos de 14 días de historia |
| `is_anomaly`, `z_threshold` | boolean, double | Score mayor al umbral, y el umbral usado |
| `history_days`, `median_log_cost`, `mad_log_cost` | bigint, double | Insumos del score, para auditarlo |

**Silver `support_tickets`** (sin partición, versión vigente): un ticket válido.

| Columna | Tipo | Significado |
|---|---|---|
| `ticket_id`, `org_id` | string | Ticket y organización (existe en `customers_orgs`) |
| `category`, `severity` | string | Normalizadas en minúsculas; severidad `low`, `medium`, `high` o `critical` |
| `created_at`, `resolved_at` | date | Creación y resolución; `resolved_at` nulo = abierto |
| `csat`, `csat_raw` | double | CSAT de 1 a 5 (nulo si estaba fuera de rango) y el valor original |
| `sla_breached` | boolean | Se incumplió el SLA |
| `is_open`, `resolution_days` | boolean, int | Abierto, y días entre creación y resolución |
| `dq_csat_out_of_range` | boolean | Flag de calidad |

**Gold `org_top_services_14d`** (partición `as_of_date`): grano organización × fecha de corte × servicio (D-17).

| Columna | Tipo | Significado |
|---|---|---|
| `org_id`, `as_of_date`, `service` | string, date, string | Grano |
| `cost_rank` | int | Puesto del servicio en la ventana; empate por nombre de servicio |
| `window_cost_usd`, `days_with_usage` | double, bigint | Costo del servicio en la ventana y días con uso |
| `org_window_cost_usd`, `share_of_org_cost` | double | Costo de la organización en la ventana y participación del servicio |
| `window_start`, `window_days`, `window_complete` | date, int, boolean | Inicio y largo de la ventana; falso si empieza antes del primer día con datos |

**Gold `revenue_by_org_month`** (partición `month`): grano organización × mes.

| Columna | Tipo | Significado |
|---|---|---|
| `invoices`, `invoices_in_quarantine` | bigint | Facturas válidas y facturas del mes que quedaron en quarantine (subtotal negativo) |
| `currencies` | string | Monedas de las facturas del mes |
| `subtotal_usd`, `credits_usd`, `taxes_usd`, `revenue_usd` | double | Importes en USD (D-10) |
| `fx_forced_invoices` | bigint | Facturas en USD con tipo de cambio corregido a 1 |
| `plan_tier`, `industry` | string | Dimensión de la organización |

**Gold `tickets_by_org_date`** (partición `ticket_date`): grano organización × día × severidad, con sumas (`tickets`, `sla_breached`, `open_tickets`, `csat_sum`, `csat_responses`, `resolution_days_sum`, `resolved_tickets`) y las tasas que salen de ellas.

**Gold `tickets_daily_by_severity`** (partición `severity`): grano día × severidad, con todos los días del calendario y la severidad `all` (D-19).

| Columna | Tipo | Significado |
|---|---|---|
| `tickets`, `sla_breached`, `open_tickets` | bigint | Tickets creados ese día, cuántos incumplieron el SLA y cuántos siguen abiertos |
| `sla_breach_rate` | double | `sla_breached / tickets`; nulo si no hubo tickets |
| `csat_avg`, `csat_responses` | double, bigint | CSAT promedio de los tickets con respuesta válida y cuántos son |
| `avg_resolution_days` | double | Días promedio de resolución de los tickets resueltos |

**Gold `genai_tokens_by_org_date`** (partición `usage_date`): grano organización × día, solo servicio `genai` (D-12).

| Columna | Tipo | Significado |
|---|---|---|
| `genai_tokens` | bigint | Tokens del día; nulo si solo hubo eventos v1 |
| `estimated_token_cost_usd` | double | `genai_tokens × precio / 10⁶` |
| `price_usd_per_million_tokens` | double | Precio usado, de `config/settings.toml` |
| `cost_usd`, `requests`, `events` | double, double, bigint | Costo registrado por los eventos, requests y eventos del día |

Todos los marts llevan `run_id` y `computed_at`.

**Quarantine** (`datalake/quarantine/<fuente>/`): `source`, `dq_rule`, `dq_reason`, `record` (la fila original en JSON), `run_id`, `quarantined_at` y la partición de la fuente.

**Cassandra** (keyspace `cloud_analytics`, `cql/schema.cql`, D-14): una tabla por consulta, con las columnas del mart que la consulta necesita, el `run_id` del mart y `loaded_at`.

| Tabla | Sale de | Clave primaria | Consulta |
|---|---|---|---|
| `org_daily_usage_by_service` | Gold diario | `((org_id), usage_date DESC, service)` | 1 |
| `org_top_services_14d` | Gold top-N | `((org_id), as_of_date DESC, cost_rank)` | 2 |
| `support_daily_tickets` | Gold tickets por severidad | `((severity), ticket_date DESC)` | 3 |
| `revenue_by_org_month` | Gold revenue | `((org_id), month DESC)` | 4 |
| `genai_tokens_by_org_date` | Gold GenAI | `((org_id), usage_date DESC)` | 5 |
| `cost_anomalies_by_date` | Gold anomalías, solo días marcados | `((usage_date), anomaly_score DESC, org_id, service)` | Analítica |

## Linaje

```
Landing (archivo)            source_file
  → Bronze (fila tipada)     + ingest_ts, ingest_date, batch_id, run_id
  → Silver (fila conformada) conserva source_file, ingest_ts, batch_id; run_id de Silver
  → Gold (agregado)          run_id y computed_at del recálculo
  → Cassandra                run_id del mart y loaded_at

Landing                Bronze               Silver                 Gold                              Cassandra
usage_events_stream →  usage_events      →  usage_events       →   org_daily_usage_by_service    →   org_daily_usage_by_service (Q1)
                                                                   ├ cost_anomaly_mart           →   cost_anomalies_by_date
                                                                   ├ org_top_services_14d        →   org_top_services_14d (Q2)
                                                                   └ genai_tokens_by_org_date    →   genai_tokens_by_org_date (Q5)
billing_monthly     →  billing_monthly   →  billing_monthly    →   revenue_by_org_month          →   revenue_by_org_month (Q4)
support_tickets     →  support_tickets   →  support_tickets    →   tickets_by_org_date
                                                                   └ tickets_daily_by_severity   →   support_daily_tickets (Q3)
customers_orgs      →  customers_orgs    →  customers_orgs     →   plan_tier, industry en los marts
resources           →  resources         →  resources          →   validación de eventos en Silver
```

Desde cualquier fila de Silver se vuelve al archivo y al micro-lote de origen. Desde Gold se llega a la corrida que la calculó, y su registro en `evidence/runs/` dice cuántas filas entraron y cuántas fueron a quarantine. Cada fila de quarantine guarda el registro original completo.

## Responsabilidades

| Rol | Qué decide o sostiene |
|---|---|
| Dueño del dato (FinOps) | Las reglas de negocio de facturación y costo: D-10, D-11, D-12 |
| Ingeniería de datos, capa batch | Bronze y Silver de maestros, reglas de calidad, quarantine |
| Ingeniería de datos, capa speed | Streaming, checkpoints, idempotencia, capa speed |
| Ingeniería de datos, serving | Modelo de Cassandra, carga y consultas; cualquier consulta nueva entra por `queries.py` con su tabla |
| Dueño del dato (Soporte) | Severidades, SLA y el tratamiento de CSAT fuera de rango |
| Dueño del dato (Producto) | Precio por millón de tokens (D-12) |
| Calidad y gobierno | Revisar quarantine en cada corrida, mantener este documento y el diccionario |

En el grupo, cada integrante cubre más de un rol (diseño v1, sección 11).

## Acceso y seguridad

- **Datos personales:** `users.email` no pasa de Bronze; en Silver queda `email_hash` (SHA-256), que sirve para cruzar pero no identifica. Los 85 recursos etiquetados `pii:true` quedan marcados en Silver (`is_pii`). Gold no tiene columnas personales.
- **Credenciales:** van en `.env`, que no se versiona (`.env.example` sin valores). Cassandra local no tiene usuario porque solo escucha en `127.0.0.1`. En un entorno compartido iría `PasswordAuthenticator` con un usuario de solo lectura para consumo y otro de escritura para la carga.
- **Acceso por zona (propuesta):** Landing y Bronze solo para ingeniería; Silver para ingeniería y analistas; Gold y Cassandra para los usuarios de negocio.
- **Cassandra:** las tablas solo exponen lo que su consulta necesita. Ninguna tiene datos personales; los tickets no llevan texto libre.
- **CI:** el workflow solo tiene permiso de escritura sobre el contenido del repositorio, para commitear la evidencia, y no usa secretos.

## Observabilidad

- **Registro por corrida** con conteos y controles; si un control falla, el proceso termina con código de error y el CI queda en rojo.
- **Carga a Cassandra:** filas, tareas, errores y segundos por tabla, y `filas_por_el_driver = 0`: ninguna fila pasa por el driver de Spark (D-18).
- **Streaming:** `streaming_progreso.csv` con filas por lote, estado, descartes por watermark y duración.
- **CI:** cada push corre los tests, el pipeline completo con Cassandra, los experimentos y la idempotencia; el resumen de la corrida muestra la salida de las consultas y el final de cada log queda como anotación.

## Evidencias

Todo lo anterior se puede verificar en `evidence/final/` (consultas, experimentos e idempotencia, generados por el CI), en los registros de `evidence/runs/` y, para la entrega 2, en `evidence/02_entrega/`.
