# Cloud Provider Analytics

Proyecto integrador de Big Data (72.80), ITBA, 2.º cuatrimestre 2026. Prof. Diego Mosquera. Grupo 9: Nicolás Martín Amarilla Díaz, Francisco Cattaneo, Juan Manuel Rilo y Gonzalo Ruiz Camauer.

Pipeline de datos para un proveedor de nube: ingesta batch y streaming de ocho fuentes, Data Lake Landing / Bronze / Silver / Gold en Parquet y marts servidos en Cassandra para FinOps, Soporte y Producto. Stack: PySpark 4.0, Structured Streaming, Parquet y Cassandra 5.0.

[![CI](https://github.com/gonrc/cloud-provider-analytics/actions/workflows/ci.yml/badge.svg?branch=final-mvp)](https://github.com/gonrc/cloud-provider-analytics/actions/workflows/ci.yml)

## Estado

| Entrega | Fecha límite | Qué incluye | Estado |
|---|---|---|---|
| 1 · Diseño y fundación | 05/10/2026 18:30 | [Documento de diseño v1](docs/diseno_v1.md), [decisiones](DECISIONS.md), repositorio inicial y [exploración de datos](notebooks/01_exploracion_landing.ipynb) | Entregada, tag `entrega-1` |
| 2 · Implementación técnica | 16/11/2026 18:30 | Pipeline Landing → Bronze → Silver → Gold → Cassandra, batch y streaming, calidad, anomalías, idempotencia. Ver [informe de la entrega 2](docs/entrega_2.md) | Entregada, tag `entrega-2` |
| Final · MVP y defensa | 07/12/2026 21:30 | Pipeline completo con los siete marts, las cinco consultas y anomalías en Cassandra, tests y CI, documentación, presentación y video. Ver [informe final](docs/entrega_final.md) | Rama `final-mvp` |

Lo que se suba después de la fecha límite de una entrega va en commits que empiezan con `feedback:`.

## Dónde está cada artefacto de la entrega final

| Artefacto | Ubicación |
|---|---|
| Informe final: checklist 4.4, respuesta a la devolución, experimentos | [`docs/entrega_final.md`](docs/entrega_final.md) |
| Diagrama de arquitectura final (lo implementado) | [`docs/img/arquitectura_final.svg`](docs/img/arquitectura_final.svg) |
| Código del pipeline | [`src/cpa/`](src/cpa/): `landing`, `bronze`, `streaming`, `silver`, `gold`, `queries`, `serving`, `pipeline` |
| Modelo y consultas de Cassandra | [`cql/schema.cql`](cql/schema.cql) y [`cql/queries.cql`](cql/queries.cql), generado desde [`src/cpa/queries.py`](src/cpa/queries.py) |
| Registro de decisiones (D-01 a D-20) | [`DECISIONS.md`](DECISIONS.md) |
| Gobierno, diccionario de datos y linaje | [`docs/gobierno.md`](docs/gobierno.md) |
| Evidencias de la corrida final, generadas por el CI | [`evidence/final/`](evidence/final/) y un registro por corrida en [`evidence/runs/`](evidence/runs/) |
| Tests y CI | [`tests/`](tests/) y [`.github/workflows/ci.yml`](.github/workflows/ci.yml) |
| Respuesta a las devoluciones | [`docs/plan_de_correcciones.md`](docs/plan_de_correcciones.md) |
| Presentación ejecutiva, 13 diapositivas en el orden del guion | [`docs/presentacion_ejecutiva.pdf`](docs/presentacion_ejecutiva.pdf) |
| Guion del video de la defensa | [`docs/guion_video.md`](docs/guion_video.md) |
| Backlog y estado de cada ítem | [`docs/backlog.md`](docs/backlog.md) |

Los artefactos de las entregas anteriores siguen en los tags [`entrega-1`](https://github.com/gonrc/cloud-provider-analytics/tree/entrega-1) y [`entrega-2`](https://github.com/gonrc/cloud-provider-analytics/tree/entrega-2).

## Qué responde

| # | Pregunta | Usuario | Tabla de Cassandra |
|---|---|---|---|
| 1 | Costos y requests diarios de una organización por servicio, en un rango de fechas | FinOps | `org_daily_usage_by_service` |
| 2 | Top-N servicios por costo acumulado en los últimos 14 días | FinOps | `org_top_services_14d` |
| 3 | Evolución diaria de tickets críticos y tasa de incumplimiento de SLA, últimos 30 días | Soporte | `support_daily_tickets` |
| 4 | Revenue mensual en USD de una organización | FinOps | `revenue_by_org_month` |
| 5 | Tokens de GenAI y costo estimado por día | Producto | `genai_tokens_by_org_date` |
| + | Días anómalos de costo, de mayor a menor score | FinOps | `cost_anomalies_by_date` |

Cada consulta lee una sola partición y Cassandra la devuelve ya ordenada: ninguna usa `ALLOW FILTERING`, `IN`, `GROUP BY` ni ordena en el cliente (D-14).

## Quickstart

### 0. Sin instalar nada: la demo en GitHub Actions

En la pestaña [Actions](https://github.com/gonrc/cloud-provider-analytics/actions/workflows/ci.yml), **Run workflow** sobre `final-mvp` corre en una máquina limpia los tests, el test de integración y el pipeline completo con Cassandra 5.0, los experimentos y la prueba de idempotencia. El resumen de la corrida muestra la salida de las seis consultas. Tarda unos 15 minutos; el pipeline solo, 2 minutos y medio.

### 1. Entorno

Requisitos: Python 3.11 o posterior, Java 17 y [uv](https://docs.astral.sh/uv/). En macOS con Homebrew:

```bash
brew install openjdk@17
export JAVA_HOME=$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home
```

```bash
git clone https://github.com/gonrc/cloud-provider-analytics.git
cd cloud-provider-analytics
make setup      # crea .venv e instala dependencias, incluido el driver de Cassandra
make test       # tests unitarios: reglas, marts, contrato del modelo de Cassandra y escritor
```

### 2. Cassandra (serving)

Con Docker:

```bash
make cassandra  # Cassandra 5.0 en un contenedor (docker-compose.yml); espera a que acepte conexiones
```

Sin Docker, el binario oficial de Apache (Java 11 o 17):

```bash
mkdir -p ~/opt && cd ~/opt
curl -LO https://dlcdn.apache.org/cassandra/5.0.9/apache-cassandra-5.0.9-bin.tar.gz
tar -xzf apache-cassandra-5.0.9-bin.tar.gz
MAX_HEAP_SIZE=1G HEAP_NEWSIZE=256M ~/opt/apache-cassandra-5.0.9/bin/cassandra
```

El pipeline busca Cassandra en `127.0.0.1:9042` (se cambia en `config/settings.toml`). `make cqlsh` abre la consola.

### 3. Pipeline

```bash
make pipeline          # Landing → Bronze → Silver → streaming → Gold → Cassandra y las seis consultas
make test-integracion  # el pipeline sobre una muestra; con Cassandra compara cada consulta contra el lake
make experimentos      # E1 a E4 y E7 a E11 del informe final
make idempotencia      # re-ejecuta el pipeline dos veces y compara conteos
make ci                # todo lo anterior, lo mismo que corre GitHub Actions
```

Salida esperada de `make pipeline`: 12 micro-lotes de 3.600 eventos, `controles fallidos: ninguno` y la salida de las seis consultas en `evidence/final/consultas_cql.txt`. Si Cassandra no responde, el pipeline lo avisa y corre igual hasta Gold.

Cada paso también se puede correr suelto: `make bronze`, `make silver`, `make stream`, `make gold`, `make serve`. `make reset` borra Bronze, Silver, Gold, quarantine y checkpoints, y deja Landing. `make consultas` regenera `cql/queries.cql` desde `src/cpa/queries.py`.

### En Google Colab

Colab ya trae PySpark 4.0.4 y Java 21, así que no hay que instalar nada. Hay dos notebooks que se abren directo desde GitHub:

- [02_pipeline_entrega2.ipynb en Colab](https://colab.research.google.com/github/gonrc/cloud-provider-analytics/blob/main/notebooks/02_pipeline_entrega2.ipynb): corre el pipeline sin serving, porque Colab no tiene Cassandra, y muestra conteos, controles, micro-lotes, quarantine y Gold. Tarda unos 7 minutos.
- [01_exploracion_landing.ipynb en Colab](https://colab.research.google.com/github/gonrc/cloud-provider-analytics/blob/main/notebooks/01_exploracion_landing.ipynb): la exploración de la entrega 1.

## Estructura

```
├── config/settings.toml   rutas y parámetros; credenciales en .env (ver .env.example)
├── data/raw/              zip del dataset de la cátedra
├── data/landing_manifest.csv   SHA-256 de cada archivo de Landing
├── src/cpa/               Landing, Bronze, streaming, Silver, Gold, consultas, serving y el pipeline
├── cql/                   keyspace, tablas y consultas de Cassandra (queries.cql se genera)
├── scripts/               experimentos, prueba de idempotencia, anotaciones del CI y armado de PDF
├── notebooks/             exploración (entrega 1) y pipeline en Colab (entrega 2)
├── tests/                 unitarios, de Spark y de integración (marcados `integration`)
├── .github/workflows/     CI: tests y pipeline completo con Cassandra
├── docker-compose.yml     Cassandra 5.0 para desarrollo
├── evidence/              salidas de cada entrega y registro por corrida
├── docs/                  diseño, informes, gobierno, backlog y guion del video
├── DECISIONS.md
└── datalake/              generado, no se versiona
```

## Convenciones

- Código, tablas y columnas en inglés y en `snake_case`, con los nombres de la fuente. Documentación en castellano.
- Ninguna lectura usa `inferSchema`: los esquemas están en `src/cpa/schemas.py`.
- Landing no se modifica. Se regenera desde el zip y se verifica por SHA-256.
- Rutas y parámetros en `config/settings.toml`. Credenciales solo en `.env`, que no se versiona.
- Columnas técnicas: `ingest_ts`, `ingest_date`, `source_file`, `run_id` (y `batch_id` en eventos). Columnas de calidad: prefijo `dq_`.
- Toda escritura es idempotente: overwrite de particiones en el lake; en Cassandra, upsert por clave primaria y, en las tablas cuyo clustering es un valor calculado, reemplazo por partición (D-18).
- Las consultas se escriben una sola vez, en `src/cpa/queries.py`; el pipeline, los tests y `cql/queries.cql` salen de ahí.

## Limitaciones conocidas

- En Colab el pipeline corre sin serving. La demo de Cassandra es local (Docker o binario) o en GitHub Actions.
- El estado de la deduplicación en streaming está acotado a una hora de llegadas. Una corrida completa dura unos minutos, así que dentro de una corrida no vence nada ([informe de la entrega 2](docs/entrega_2.md), experimento E1).
- La carga a Cassandra usa el driver de Python desde los executors, porque el conector de Spark para Cassandra no tiene versión para Spark 4 (D-02, D-18).
- Las tablas reemplazadas por partición dejan tombstones hasta que Cassandra compacta (D-18, experimento E8).
- El dataset no trae etiquetas de anomalía: el umbral se eligió por estabilidad, no por precisión medida (D-11).
