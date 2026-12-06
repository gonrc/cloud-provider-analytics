# Guion del video de la defensa · entrega final

Cloud Provider Analytics · Big Data (72.80) · ITBA · Grupo 9

Duración objetivo: 14 minutos. Hablan los cuatro integrantes, cada uno entre 3 y 4 minutos. El reparto por nombre es una propuesta: conviene que cada bloque lo cuente quien más trabajó esa parte.

La consigna pide que la defensa explique arquitectura, decisiones, limitaciones, resultados y próximos pasos (4.4), y la rúbrica pondera funcionamiento end-to-end (25%), coherencia arquitectónica (15%), procesamiento (15%), serving (10%), analítica (10%), gobierno (10%), ingeniería y reproducibilidad (10%) y defensa (5%). El guion sigue ese orden y le da más tiempo a lo que más pesa y a lo que la devolución de la entrega 2 pidió mejorar: el serving.

## Antes de grabar

- [ ] Correr el workflow **CI** sobre `final-mvp` desde la pestaña Actions (Run workflow) y esperar que termine en verde. La demo se graba sobre esa corrida.
- [ ] Tener abiertas, en pestañas, en este orden:
  1. el diagrama `docs/img/arquitectura_final.svg`;
  2. la corrida verde de Actions, con el **resumen** (Summary) a la vista;
  3. `src/cpa/queries.py` y `cql/schema.cql`;
  4. `evidence/final/consultas_cql.txt`;
  5. `evidence/final/exp_e8_top_n_v1_vs_v2.csv` y `exp_e9_carga_driver_vs_executors.csv`;
  6. `DECISIONS.md` en D-16;
  7. `docs/entrega_final.md`.
- [ ] Tener abierta la presentación, [`presentacion_ejecutiva.pdf`](presentacion_ejecutiva.pdf): sigue el orden de los bloques y la tabla de abajo dice qué diapositivas van con cada uno. Las diapositivas muestran las cifras; la demo se hace sobre las pestañas.
- [ ] Opcional, si alguien tiene Docker: `make cassandra` y `make pipeline` en una terminal, para mostrar `cqlsh` en vivo además del CI.
- [ ] Grabar con la pantalla compartida y la cámara de quien habla. Fuente del editor grande (zoom 150%).
- [ ] Cronometrar un ensayo. A 140 palabras por minuto el texto dura unos 14 minutos. Si se pasa de 15, recortar primero la lista de consultas del bloque 4 (alcanza con mostrar la 2, la 4 y las anomalías).

## Estructura

| Bloque | Tiempo | Quién | Qué cubre | Diapositivas | Peso en la rúbrica |
|---|---|---|---|---|---|
| 1. Problema y resultado | 0:00 – 1:30 | Nicolás | Caso, usuarios, qué entregamos, cómo se demuestra | 1 a 3 | Defensa |
| 2. Arquitectura | 1:30 – 3:15 | Francisco | Lambda, zonas del lake, por qué así | 4 y 5 | Coherencia arquitectónica |
| 3. Procesamiento y calidad | 3:15 – 5:30 | Juan Manuel | Batch y streaming, late data, reglas, D-16, marts | 6 | Procesamiento, end-to-end |
| 4. Serving query-first y demo | 5:30 – 9:15 | Gonzalo | Respuesta a la devolución, modelo de Cassandra, demo de las consultas, E7 y E8 | 7 a 9 | Serving, end-to-end |
| 5. La carga a Cassandra | 9:15 – 10:15 | Juan Manuel | Carga desde los executors, E9, tombstones | 9 | Serving, procesamiento |
| 6. Analítica | 10:15 – 11:45 | Nicolás | Anomalías, métricas, límites, E11 | 10 | Analítica |
| 7. Gobierno, pruebas y reproducibilidad | 11:45 – 13:15 | Francisco | Controles, linaje, tests, CI, idempotencia | 11 | Gobierno, ingeniería |
| 8. Limitaciones, próximos pasos y cierre | 13:15 – 14:15 | Juan Manuel y Gonzalo | Lo que no resolvimos y qué haríamos | 12 y 13 | Defensa |

Cada integrante habla entre 3 y 4 minutos.

---

## Bloque 1 · Problema y resultado (Nicolás, 1:30)

**En pantalla:** el README en GitHub, con el badge de CI en verde y la tabla "Qué responde".

> Hola, somos el grupo 9: Nicolás Amarilla Díaz, Francisco Cattaneo, Juan Manuel Rilo y Gonzalo Ruiz Camauer. Este es Cloud Provider Analytics.
>
> El caso es un proveedor de nube que necesita responder preguntas de tres áreas. FinOps quiere ver costos por organización y servicio, el ranking de servicios de las últimas dos semanas, el revenue mensual y los días con gasto anómalo. Soporte quiere la evolución de los tickets críticos y del incumplimiento de SLA. Producto quiere el uso de GenAI en tokens y su costo.
>
> Los datos vienen de ocho fuentes: siete CSV de maestros y facturación, y 43.200 eventos de uso que llegan como 120 archivos en streaming.
>
> Lo que entregamos es un pipeline que va de los archivos originales hasta Cassandra: Landing, Bronze, Silver y Gold en Parquet, con Spark batch y Structured Streaming, y seis tablas en Cassandra que responden las cinco consultas del enunciado más la de anomalías.
>
> Y algo que cambiamos para esta entrega: todo eso corre solo, en una máquina limpia, en GitHub Actions. Cada push levanta Cassandra en un contenedor, corre los tests, el pipeline completo, los experimentos y la prueba de idempotencia. Esa es nuestra demo reproducible, y es la que vamos a mostrar.

**Dato para tener a mano:** el CI tarda unos 15 minutos de punta a punta; el pipeline solo, 2 minutos y medio, con 27 controles en verde.

---

## Bloque 2 · Arquitectura (Francisco, 1:45)

**En pantalla:** `docs/img/arquitectura_final.svg`. Señalar cada parte mientras se nombra.

> La arquitectura es Lambda, y cada caja del diagrama es un módulo de `src/cpa`.
>
> A la izquierda, las fuentes caen en Landing tal cual llegan. Landing es de solo lectura y se verifica con el SHA-256 de cada archivo: si alguien la modifica, el pipeline no arranca.
>
> Arriba está la capa batch: ingesta de los siete CSV a Bronze con esquema explícito, Silver con las reglas de calidad, y Gold con siete marts para FinOps, Soporte y Producto.
>
> Abajo, la capa speed: Structured Streaming lee los eventos de a diez archivos por micro-lote, deduplica por `event_id` con un watermark de una hora sobre el momento de llegada, y en el `foreachBatch` recalcula Silver y Gold de las fechas que tocó ese lote.
>
> ¿Por qué el watermark sobre la llegada y no sobre la fecha del evento? Porque en este dataset cada archivo trae eventos de los 60 días. Lo medimos en la entrega 2: el patrón de clase, con watermark sobre la fecha del evento y ventana diaria en modo append, pierde el 84% de los eventos. Por eso la capa speed recalcula por fecha y la capa batch deja la cifra definitiva.
>
> A la derecha, el cambio grande de esta entrega: arriba de Cassandra está `queries.py`, donde las consultas se escriben una sola vez, y de ahí salen las tablas. Eso lo va a contar Gonzalo.
>
> Abajo, lo transversal: calidad, metadatos, linaje, seguridad, observabilidad y, ahora, pruebas y CI.

**Si preguntan por qué no Kappa:** las cifras de costo tienen que ser exactas para FinOps y los eventos llegan muy desordenados; la capa batch recalcula todo desde Silver y no depende de que el streaming haya visto cada evento a tiempo (D-15).

---

## Bloque 3 · Procesamiento y calidad (Juan Manuel, 2:15)

**En pantalla:** el resumen de la corrida de Actions, sección de controles; después `DECISIONS.md` en D-16.

> El procesamiento tiene tres ideas.
>
> Primero, nada se pierde sin dejar rastro. En cada capa, lo que entra es igual a lo que sigue más lo que va a quarantine, y el registro de la corrida lo controla. Los 43.200 eventos quedan en 42.989 en Silver y 211 en quarantine, cada uno con la regla, el motivo y el registro original.
>
> Segundo, los tardíos no se descartan. Desde el segundo micro-lote casi todos los eventos son tardíos respecto de lo ya visto. Quedan marcados y se cuentan en el mart, pero suman.
>
> Tercero, las reglas son de negocio, no filtros técnicos. La devolución nos pidió defender así los 211 eventos con costo negativo, y es la decisión D-16.
>
> Un evento de uso registra consumo. En estos 211, el consumo es positivo, por ejemplo horas de CPU, pero el costo es negativo. Ninguno trae consumo negativo. Están repartidos en 67 organizaciones, los seis servicios y 58 de los 60 días: no hay un servicio ni un período que los explique. Suman -917 dólares, el 0,6% del costo.
>
> Si los sumáramos como créditos, 35 días de Gold quedarían con costo negativo, y los créditos ya existen en el sistema: están en facturación. Si tomáramos el valor absoluto, estaríamos inventando un dato. Así que la regla es: un costo menor a -0,01 en un evento de uso es un error de la fuente. Y es reversible: el registro original está en quarantine, y si FinOps dijera que son créditos, se cambia el umbral en la configuración y se reprocesa.
>
> Con eso, Gold tiene siete marts. El diario por organización y servicio, que suma 148.351 dólares, igual que Silver. Y los nuevos: el top-N de 14 días, revenue mensual, tickets por severidad y día, y tokens de GenAI. Cada uno tiene su control de reconciliación contra Silver, y si un control falla, el CI queda en rojo.

**Si preguntan por los tickets:** Silver de tickets manda a quarantine los de organizaciones inexistentes y los resueltos antes de crearse; el CSAT fuera de 1 a 5 pasa a nulo con un flag; un ticket sin fecha de resolución está abierto.

---

## Bloque 4 · Serving query-first y demo (Gonzalo, 3:45)

**En pantalla:** `src/cpa/queries.py`, después `cql/schema.cql`, después `evidence/final/consultas_cql.txt` o el resumen de Actions, y por último los CSV de E7 y E8.

> La devolución de la entrega 2 nos puso 8,5 en serving y fue muy concreta: el top-N no estaba resuelto por un modelo query-first, y parte del trabajo se hacía con pandas en el driver. La frase fue que Cassandra tiene que ser un producto del diseño de consultas, no un lugar al que se manda un DataFrame. Eso es lo que rehicimos.
>
> *(queries.py)* Empezamos por las consultas. Están escritas una sola vez, acá. De este archivo salen el `queries.cql` del repositorio, lo que ejecuta el pipeline y lo que verifican los tests.
>
> *(schema.cql)* Y cada tabla sale de su consulta: la clave de partición es lo que la consulta fija por igualdad, y el clustering es el orden en que tiene que salir la respuesta. Hay un test que lo verifica para las seis: cada consulta lee una sola partición, respeta el orden del clustering y no usa `ALLOW FILTERING`, `IN`, `GROUP BY` ni `ORDER BY`.
>
> El caso que nos marcaron es el top-N. Antes teníamos una tabla por organización, servicio y día, y la consulta necesitaba un `IN` con los seis servicios, un `GROUP BY`, y ordenar en el cliente. Ahora Spark calcula en Gold, para cada organización y cada fecha de corte, el costo de cada servicio en la ventana de 14 días y su puesto. La tabla tiene la organización como partición y la fecha de corte y el puesto como clustering. La consulta es `LIMIT 3`, y Cassandra devuelve el top-3 ya ordenado.
>
> *(consultas_cql.txt)* Esta es la salida de las seis consultas en la corrida del CI. *(Recorrer una por una, una frase cada una:)*
>
> - La 1: los costos diarios de la organización de mayor gasto en su última semana, por servicio: 34 filas.
> - La 2: el top-3 de servicios de los últimos 14 días al 31 de agosto: analytics, genai y compute, con su participación en el costo.
> - La 3: los tickets críticos de los últimos 30 días, una fila por día aunque no haya tickets: 17 tickets, ninguno con el SLA incumplido, 5 abiertos.
> - La 4: el revenue de los tres meses en dólares; junio se facturó en euros y está convertido.
> - La 5: tokens de GenAI por día, con el costo estimado por tokens y el costo registrado por la plataforma. Publicamos los dos porque el costo de los eventos no corresponde a los tokens (D-12).
> - Y las anomalías del 17 de julio, de la más anómala a la menos: una organización gastó 27 dólares en networking contra 1,70 de su día típico.
>
> *(E7)* ¿Cómo sabemos que están bien? El experimento E7 calcula cada respuesta desde Silver, sin pasar por los marts, y la compara con lo que devuelve Cassandra, en el mismo orden. Las seis coinciden.
>
> *(E8)* El E8 mide el cambio del top-N con el tracing de Cassandra. Para el top-3 de la organización de ejemplo, la tabla de la entrega 2 leía 68 filas, cada día de cada servicio, y devolvía seis sumas que ordenábamos nosotros. La nueva lee tres filas y las devuelve en orden. Mismo resultado: analytics, genai, compute.

**Si preguntan qué pasa con más organizaciones:** el top-N son 15.599 filas para 80 organizaciones y 60 fechas de corte; con 10.000 organizaciones serían unos 12 millones por año, en particiones de unas 1.200 filas por organización y año. Cassandra lo maneja; si la historia creciera mucho, se agrega el año a la clave de partición (D-17).

---

## Bloque 5 · La carga a Cassandra (Juan Manuel, 1:00)

**En pantalla:** `src/cpa/serving.py` (función `make_writer`), el registro de la corrida en `evidence/runs/` y `exp_e9_carga_driver_vs_executors.csv`.

> La otra mitad de la devolución era la carga. Ya no pasa por pandas: Spark reparte cada mart por la clave de partición de Cassandra y cada executor escribe su parte con el driver de Python. Al driver de Spark solo vuelve un resumen por tarea, y el registro de la corrida lo muestra: 28.658 filas cargadas en las seis tablas, cero errores, cero filas por el driver. En E9 comparamos los dos caminos con el mart diario: a este tamaño tardan lo mismo, unos 2 segundos, pero antes las 11.050 filas pasaban por la memoria del driver y escribía un solo proceso; ahora escriben 8 tareas en paralelo y eso crece con el clúster.
>
> Usamos el driver de Python y no el conector de Spark porque el conector no tiene versión para Spark 4. Es el mismo patrón que usa el conector; cuando salga, se cambia una función.

**Si preguntan por el borrado y los tombstones:** las tablas del top-N y de anomalías tienen un valor calculado en el clustering; si el ranking cambia, un upsert dejaría la fila vieja. Por eso se reemplazan por partición: un DELETE con timestamp t y los INSERT con t+1. El costo son tombstones, que Cassandra purga al compactar; E8 mide cuántos lee la consulta (D-18).

---

## Bloque 6 · Analítica (Nicolás, 1:30)

**En pantalla:** la salida de la consulta de anomalías y `exp_e3_umbral_anomalias.csv`.

> El componente analítico es detección de anomalías de costo. Para cada organización y servicio, comparamos el costo de cada día con su propia historia usando un z robusto: mediana y MAD sobre el logaritmo del costo. Un día es anómalo si el score pasa 3,5 y hay al menos 14 días de historia.
>
> Elegimos un método robusto porque los picos que queremos encontrar inflarían una media y un desvío estándar. Y comparamos contra la historia propia para no marcar a una organización grande solo por gastar más que las chicas.
>
> Las métricas: con 3,5 se marca el 0,57% de los días, y moviendo el umbral medio punto el resultado cambia de forma gradual (E3). Ahora además el resultado está en Cassandra, en una tabla por día ordenada por score: FinOps abre un día y ve primero lo más anómalo.
>
> Y medimos una limitación nuestra en E11: el score usa toda la historia, incluidos días posteriores. Si se calcula solo con el pasado, como pasaría en producción, el 89% de los días que marcamos se siguen marcando, y aparecen algunos más, porque la línea base es más corta. Así que el resultado no depende de mirar el futuro, pero en producción habría que recalibrar el umbral.
>
> El dataset no trae etiquetas, así que no podemos medir precisión: el umbral queda como parámetro y lo decide FinOps.

---

## Bloque 7 · Gobierno, pruebas y reproducibilidad (Francisco, 1:30)

**En pantalla:** `docs/gobierno.md` (tabla de controles), la carpeta `tests/`, el workflow de Actions y `evidence/final/idempotencia.csv`.

> Gobierno. Cada control tiene un lugar y una consecuencia: reglas de calidad con quarantine, conteos en cada capa, reconciliación de cada mart contra Silver, conteo de cada tabla de Cassandra contra su mart. Linaje: desde cualquier fila de Silver se vuelve al archivo y al micro-lote de origen, y desde Cassandra a la corrida que cargó la fila. Seguridad: el email de los usuarios no pasa de Bronze, en Silver queda hasheado, y Gold y Cassandra no tienen datos personales.
>
> Pruebas. La devolución también marcó que teníamos pocos tests. Pasamos de 10 a 66: reglas de calidad, cada mart nuevo, el contrato del modelo de Cassandra, el escritor con una sesión falsa, y un test de integración que corre el pipeline completo sobre una muestra y compara las seis consultas de Cassandra contra el lake.
>
> Reproducibilidad. Todo eso corre en GitHub Actions en cada push, en una máquina limpia, con Cassandra en un contenedor. La evidencia que está en el repositorio, en `evidence/final`, la commitea el propio CI: no sale de la máquina de ninguno de nosotros.
>
> E idempotencia: el pipeline se corre dos veces más, una con el checkpoint del streaming borrado, y los 31 conteos que tomamos dan igual, incluidas las seis tablas de Cassandra.

---

## Bloque 8 · Limitaciones, próximos pasos y cierre (Juan Manuel y Gonzalo, 1:00)

**En pantalla:** `docs/entrega_final.md`, sección de limitaciones.

**Juan Manuel:**

> Las limitaciones que conocemos. Colab no tiene Cassandra, así que ahí el pipeline corre hasta Gold; la demo completa es local con Docker o en Actions. Las tablas que se reemplazan por partición dejan tombstones hasta la compactación. Y el umbral de anomalías no está validado con etiquetas, porque el dataset no las tiene.
>
> Lo que haríamos después: el conector de Spark para Cassandra cuando salga para Spark 4, el streaming en modo continuo con alertas sobre sus métricas, un usuario de solo lectura en Cassandra para el consumo y compactar los archivos chicos de quarantine.

**Gonzalo:**

> Para cerrar: el pipeline va de los archivos originales hasta las respuestas de cada área, y cada decisión tiene su experimento. Para esta entrega llevamos ese mismo criterio al serving: primero las consultas, después las tablas, y la respuesta sale de Cassandra tal como la necesita el usuario. Todo se puede volver a correr desde la pestaña Actions. Gracias.

---

## Preguntas probables y respuesta corta

| Pregunta | Respuesta | Dónde está |
|---|---|---|
| ¿Por qué precalcular el top-N y no calcularlo al leer? | CQL no ordena por un agregado. Precalcular en Spark deja a Cassandra solo leer N filas ya ordenadas, y el costo de escritura es chico | D-17, E8 |
| ¿Por qué una tabla por consulta si se repiten datos? | En Cassandra se modela por consulta; la repetición se controla con el conteo de cada carga y con E7 | D-14 |
| ¿Qué pasa si se cae una tarea a mitad de la carga? | Spark reintenta la tarea; los INSERT son upsert y el borrado usa un timestamp fijo, así que reintentar no duplica ni borra filas nuevas | D-18 |
| ¿Por qué watermark sobre la llegada? | Cada archivo trae los 60 días; sobre la fecha del evento se perdía el 84% (E2) | D-06, D-15 |
| ¿Por qué no Delta Lake? | La consigna pide Parquet y la idempotencia ya está resuelta con overwrite por partición | D-08 |
| ¿Cómo sé que Cassandra devuelve lo correcto? | E7 y el test de integración comparan cada consulta contra Silver, en el mismo orden | `tests/test_integration.py` |
| ¿Por qué severidad como partición en tickets? | Por organización hay 12 tickets en cuatro meses; la serie diaria estaría vacía. Con severidad, la consulta lee 30 filas de una partición | D-19 |
| ¿Cómo escala la deduplicación del streaming? | El estado guarda una hora de llegadas; a la escala del diseño son unos 9 millones de claves y conviene RocksDB | Entrega 2, E1 |
| ¿Qué hicieron con la devolución? | Tabla de respuestas por observación | `docs/plan_de_correcciones.md` |
