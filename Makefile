# Requiere Java 17 (o 21) en JAVA_HOME. En macOS con Homebrew:
#   export JAVA_HOME=$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home
# Serving: Cassandra escuchando en 127.0.0.1:9042 (`make cassandra` con Docker, o el
# binario de Apache; ver README, sección Cassandra).
PY ?= .venv/bin/python
CASSANDRA_HOME ?= $(HOME)/opt/apache-cassandra-5.0.9
export PYTHONPATH := src

.PHONY: setup landing explore bronze silver stream gold serve pipeline pipeline-sin-serving \
        experimentos idempotencia consultas cassandra cassandra-stop cqlsh test test-integracion \
        ci clean reset pdf

setup:
	uv venv --python 3.11 .venv
	uv pip install --python $(PY) -r requirements-dev.txt

landing:
	$(PY) -m cpa.landing

explore: landing
	$(PY) -m nbconvert --to notebook --execute --inplace notebooks/01_exploracion_landing.ipynb

# Pasos sueltos, en el orden del pipeline.
bronze: landing
	$(PY) -m cpa.bronze

silver:
	$(PY) -m cpa.silver

stream:
	$(PY) -m cpa.streaming

gold:
	$(PY) -m cpa.gold

serve:
	$(PY) -m cpa.serving --consultas

# Todo junto: Landing, Bronze batch, Silver de maestros, streaming con capa speed,
# capa batch, los siete marts de Gold y Cassandra con las consultas.
pipeline:
	$(PY) -m cpa.pipeline

# Igual, sin Cassandra (por ejemplo en Colab).
pipeline-sin-serving:
	$(PY) -m cpa.pipeline --sin-serving

experimentos:
	$(PY) scripts/experimentos.py

# Re-ejecuta el pipeline dos veces (mismo checkpoint y checkpoint borrado) y compara conteos.
idempotencia:
	$(PY) scripts/idempotencia.py

# Regenera cql/queries.cql desde src/cpa/queries.py.
consultas:
	$(PY) -m cpa.queries

# Cassandra 5.0 en Docker (docker-compose.yml). Espera a que acepte conexiones.
cassandra:
	docker compose up -d --wait

cassandra-stop:
	docker compose down

# cqlsh del contenedor si está corriendo; si no, el del binario de Apache.
cqlsh:
	@if docker ps --format '{{.Names}}' 2>/dev/null | grep -q '^cpa-cassandra$$'; then \
		docker exec -it cpa-cassandra cqlsh; \
	else \
		$(PY) $(CASSANDRA_HOME)/bin/cqlsh.py; \
	fi

# Tests unitarios: reglas, marts, modelo de Cassandra y escritor. Unos 2 minutos.
test:
	$(PY) -m pytest -q -m "not integration"

# Pipeline completo sobre una muestra; con Cassandra levantada compara las seis consultas.
test-integracion:
	$(PY) -m pytest -q -m integration

# Lo mismo que corre GitHub Actions (.github/workflows/ci.yml).
ci: test test-integracion pipeline experimentos idempotencia

# Borra lo derivado del Data Lake (Bronze, Silver, Gold, quarantine, checkpoints).
# Landing queda: es la fuente y se verifica contra el manifiesto.
reset:
	rm -rf datalake/bronze datalake/silver datalake/gold datalake/quarantine datalake/_checkpoints datalake/_experimentos

# Borra todo lo derivado, Landing incluida. Se vuelve a extraer del zip con `make landing`.
clean:
	chmod -R u+w datalake 2>/dev/null || true
	rm -rf datalake spark-warehouse metastore_db derby.log

# Regenera el PDF de un documento después de editar el Markdown. Necesita Chrome y conexión.
DOC ?= docs/entrega_final.md
pdf:
	$(PY) scripts/build_pdf.py $(DOC)
