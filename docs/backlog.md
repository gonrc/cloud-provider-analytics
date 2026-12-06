# Backlog del MVP final

Priorizado el 16/11/2026, después de la entrega 2, y actualizado el 06/12/2026 con el estado de cada ítem en la rama `final-mvp`. Las categorías siguen la consigna (6.2): lo obligatorio para la entrega final del 07/12/2026, lo deseable si no pone en riesgo lo obligatorio, y lo que queda fuera de alcance.

## Obligatorio

| # | Ítem | Por qué | Estado | Dónde |
|---|---|---|---|---|
| 1 | Mart `revenue_by_org_month` y consulta 4 en Cassandra | Consulta mínima 4 (7.4) | Hecho | `gold.build_revenue`, tabla `revenue_by_org_month`; muestra también las facturas en quarantine |
| 2 | Silver de `support_tickets` (CSAT fuera de rango a nulo, abiertos sin `resolved_at`), mart `tickets_by_org_date` y consulta 3 | Consulta mínima 3 | Hecho | `silver.build_tickets`, `gold.build_tickets`, tabla `support_daily_tickets` (D-19) |
| 3 | Mart `genai_tokens_by_org_date` con los dos costos de D-12 y consulta 5 | Consulta mínima 5 | Hecho | `gold.build_genai`, tabla `genai_tokens_by_org_date` |
| 4 | Una tabla query-first por consulta nueva, con su CQL y su comparación contra el lake | Evidencia obligatoria de 7.4 | Hecho | `queries.py`, `cql/`, experimento E7 y test de integración |
| 5 | `cost_anomaly_mart` en Cassandra y métricas del componente analítico | Analítica integrada con métricas y limitaciones (7.2.6) | Hecho | Tabla `cost_anomalies_by_date`; E3 y E11 |
| 6 | Validar el Quickstart desde un entorno limpio | Criterio 7.6 | Hecho | GitHub Actions corre el Quickstart en una máquina limpia en cada push (D-20) |
| 7 | Test de integración: el pipeline completo sobre una muestra chica, con conteos esperados | Pruebas (7.2.8) | Hecho | `tests/test_integration.py` |
| 8 | Presentación ejecutiva, video y guion de la defensa con participación de los cuatro | Artefactos finales (7.5) | Guion y presentación hechos; el video, a cargo del grupo | `docs/guion_video.md`, `docs/presentacion_ejecutiva.pdf` |
| 9 | Diagrama y documentación finales consistentes con el código | Criterio 7.6 | Hecho | `docs/img/arquitectura_final.svg`, `docs/entrega_final.md`, `docs/gobierno.md`, `DECISIONS.md` |

Sumados después de la devolución de la entrega 2:

| # | Ítem | Estado | Dónde |
|---|---|---|---|
| 16 | Top-N con un modelo query-first dedicado | Hecho | `org_top_services_14d` (D-17), E8 |
| 17 | Carga a Cassandra sin pandas ni el driver de Spark | Hecho | `serving.make_writer` (D-18), E9 |
| 18 | Defender la regla `costo_negativo` como regla de negocio | Hecho | D-16, E10 |
| 19 | Más tests y automatización | Hecho | `tests/`, `.github/workflows/ci.yml` |

## Deseable

| # | Ítem | Motivo | Estado |
|---|---|---|---|
| 10 | Compactar quarantine de eventos y particionar `tickets_by_org_date` por mes | Hoy son 58 y 115 archivos de unos 5 KB (experimento E4) | Pendiente |
| 11 | Partición de Cassandra por organización y mes | Con más historia, una partición por organización crece sin límite | Pendiente; el tamaño actual está acotado por la retención (D-14) |
| 12 | Alertas sobre las métricas del streaming (`inputRowsPerSecond` mayor a `processedRowsPerSecond`, filas en estado) | Observabilidad que pide la clase de Structured Streaming | Pendiente; las métricas ya se registran |
| 13 | Usuario de solo lectura en Cassandra (`PasswordAuthenticator`) | Separar el acceso de consumo del de carga | Pendiente |
| 14 | Demo con `trigger(processingTime=...)` además de `availableNow` | Mostrar el streaming en modo continuo | Pendiente |
| 15 | Tablero de visualización sobre Cassandra | Consumo por FinOps | Pendiente |

## Fuera de alcance

| Ítem | Motivo |
|---|---|
| Delta Lake, Iceberg | La consigna pide Parquet y la idempotencia ya está resuelta sin `MERGE` (D-08) |
| Kafka u otro broker | La fuente del caso es un directorio de archivos |
| Clúster multinodo de Spark o Cassandra | El volumen de la muestra no lo justifica; el diseño ya es distribuido |
| Real-Time Mode, CDC, transformWithState | No los necesita ninguna consulta del caso |
