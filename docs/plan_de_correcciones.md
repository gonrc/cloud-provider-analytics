# Plan de correcciones posterior a la entrega 1

Devolución del profesor del 05/10/2026, por mail: puntaje de rúbrica 9,98 sobre 10, sin penalización por uso de IA. No hubo observaciones de corrección obligatoria. La única dimensión por debajo de 10 fue "Defensa / respuesta al feedback" (9,5), y la recomendación para la segunda entrega fue mantener la actitud experimental: decisión, hipótesis, ejecución, evidencia y conclusión.

El plan toma esa recomendación como método de trabajo de la entrega 2.

| # | Observación | Prioridad | Responsable | Fecha objetivo | Evidencia esperada | Estado |
|---|---|---|---|---|---|---|
| 1 | Mantener la actitud experimental en cada decisión nueva | Recomendada | Grupo | 16/11/2026 | Cada decisión de la entrega 2 con hipótesis, ejecución, evidencia y conclusión: [informe, sección 4](entrega_2.md#4-experimentos) y `evidence/02_entrega/exp_*.csv` | Hecho |
| 2 | Reforzar la defensa de los trade-offs (dimensión con 9,5) | Recomendada | Grupo | 16/11/2026 | Decisiones nuevas o cerradas con alternativas y evidencia: D-09, D-11, D-13, D-14 y D-15 en `DECISIONS.md` | Hecho |
| 3 | Actualizar la arquitectura para que muestre lo implementado (consigna 6.2) | Obligatoria | Grupo | 16/11/2026 | `docs/img/arquitectura_v2.svg` | Hecho |
| 4 | Cerrar las decisiones que la entrega 1 dejó abiertas para esta etapa | Obligatoria | Grupo | 16/11/2026 | D-09 (serving en Cassandra local) y D-11 (criterio de anomalías) | Hecho |

# Plan de correcciones posterior a la entrega 2

Devolución del profesor de la entrega 2: puntaje de rúbrica 9,30 sobre 10, nota final 9, sin penalización por uso de IA. Las dos dimensiones más bajas fueron Serving / persistencia (8,5) y Pruebas y reproducibilidad (8,5). El pedido para el final: "elevar el mismo estándar al serving. Cassandra debería ser un producto del diseño de consultas, no un lugar al que se envía un DataFrame para luego completar el trabajo en memoria del cliente".

| # | Observación | Dimensión | Qué se hizo | Evidencia | Estado |
|---|---|---|---|---|---|
| 1 | Parte del serving se apoya en pandas y en el driver | Serving, Pruebas | La carga corre en los executors con `mapPartitions`; al driver solo vuelve un resumen por tarea. `serving.py` no importa pandas (D-18) | `src/cpa/serving.py`, conteo `filas_por_el_driver = 0` en el registro de la corrida, experimento E9 | Hecho |
| 2 | El top-N no está resuelto por un modelo query-first dedicado | Serving | Mart `org_top_services_14d` con el ranking precalculado por fecha de corte y tabla `((org_id), as_of_date DESC, cost_rank)`: la consulta 2 es `LIMIT N` sobre una partición, sin `IN`, `GROUP BY` ni orden en el cliente (D-17) | E8 (filas que lee Cassandra antes y después), E7 | Hecho |
| 3 | Cassandra como producto del diseño de consultas | Serving | Las consultas se definen una vez en `queries.py` y cada tabla sale de su consulta. Un test de contrato verifica que todas leen una partición en el orden del clustering (D-14, revisada) | `tests/test_serving_model.py`, `cql/queries.cql` generado | Hecho |
| 4 | Defender los 211 costos negativos como regla de negocio | Procesamiento | Regla `costo_negativo` documentada como regla de negocio, con su perfil y el impacto de las alternativas (D-16) | E10, `DECISIONS.md` | Hecho |
| 5 | Automatización y cobertura menores que en las entregas más fuertes | Pruebas | De 10 a 66 tests: marts, contrato del modelo, escritor de Cassandra y un test de integración de Landing a Cassandra. GitHub Actions corre todo en cada push, con Cassandra en un contenedor (D-20) | `.github/workflows/ci.yml`, `tests/` | Hecho |
| 6 | Mantener el método experimental en lo nuevo | Todas | Cada decisión nueva tiene su experimento: E7 a E11 | [Informe final, sección 5](entrega_final.md#5-experimentos) | Hecho |
