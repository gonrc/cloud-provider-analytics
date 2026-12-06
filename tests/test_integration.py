"""Integración: el pipeline completo sobre una muestra real, de Landing a Cassandra.

Usa todas las fuentes batch y 20 de los 120 archivos de eventos (2 micro-lotes). Si hay
Cassandra (en CI, un contenedor), carga los seis marts en un keyspace propio y compara
cada consulta contra la respuesta de referencia calculada desde Silver.

    pytest -m integration
"""
import copy
import os
import stat
from datetime import timedelta
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from cpa import bronze, gold, queries, reference, serving, silver, streaming
from cpa.config import load_settings
from cpa.landing import extract
from cpa.runlog import Run

pytestmark = pytest.mark.integration
EVENT_FILES = 20


@pytest.fixture(scope="module")
def sample(spark, tmp_path_factory):
    cfg = copy.deepcopy(load_settings())
    base = tmp_path_factory.mktemp("lake")
    for k in ("landing", "bronze", "silver", "gold", "quarantine", "checkpoints", "evidence", "evidence_out"):
        cfg["paths"][k] = str(base / k)
    cfg["spark"]["shuffle_partitions"] = 2
    cfg["serving"]["keyspace"] = "cloud_analytics_test"
    extract(cfg["paths"]["raw_zip"], cfg["paths"]["landing"])
    for f in sorted((Path(cfg["paths"]["landing"]) / "usage_events_stream").glob("*.jsonl"))[EVENT_FILES:]:
        os.chmod(f, stat.S_IWUSR | stat.S_IRUSR)
        f.unlink()

    serving_on = serving.available(cfg)
    run = Run("integracion", cfg["paths"]["evidence"])
    for name in bronze.BATCH_SOURCES:
        bronze.ingest_source(spark, cfg, name, run)
    silver.build_masters(spark, cfg, run)
    lotes, _ = streaming.run_stream(spark, cfg, run, speed=True, serving_on=serving_on)
    silver.build_events(spark, cfg, run).unpersist()
    gold.build_daily(spark, cfg, run)
    gold.build_marts(spark, cfg, run)
    if serving_on:
        serving.load_all(spark, cfg, run)
    return {"cfg": cfg, "run": run, "lotes": lotes, "serving": serving_on}


def test_todos_los_controles_pasan(sample):
    failed = {k: v["detail"] for k, v in sample["run"].checks.items() if not v["ok"]}
    assert not failed


def test_no_se_pierden_eventos(sample):
    c = sample["run"].counts
    assert sum(lote["filas_bronze"] for lote in sample["lotes"]) == EVENT_FILES * 360
    assert c["silver.usage_events"]["bronze"] == c["silver.usage_events"]["silver"] + c["silver.usage_events"]["quarantine"]
    assert c["silver.support_tickets"]["bronze"] == 1000


def test_todos_los_marts_tienen_filas(spark, sample):
    gold_dir = sample["cfg"]["paths"]["gold"]
    for mart in ("finops/org_daily_usage_by_service", "finops/cost_anomaly_mart", "finops/org_top_services_14d",
                 "finops/revenue_by_org_month", "support/tickets_by_org_date", "support/tickets_daily_by_severity",
                 "product/genai_tokens_by_org_date"):
        assert spark.read.parquet(f"{gold_dir}/{mart}").count() > 0, mart


def _params(spark, cfg) -> dict:
    """Parámetros de la demo adaptados a la muestra: la organización de mayor costo y su último día."""
    e = spark.read.parquet(cfg["paths"]["silver"] + "/usage_events")
    org = e.groupBy("org_id").agg(F.sum("cost_usd_increment").alias("c")).orderBy(F.desc("c")).first().org_id
    as_of = e.agg(F.max("event_date")).first()[0]
    a = spark.read.parquet(cfg["paths"]["gold"] + "/finops/cost_anomaly_mart").filter("is_anomaly")
    top_day = a.groupBy("usage_date").count().orderBy(F.desc("count"), "usage_date").first()
    return {**queries.DEMO, "org_id": org, "as_of": as_of, "hasta": as_of, "desde": as_of - timedelta(days=6),
            "desde_14d": as_of - timedelta(days=13), "desde_30d": as_of - timedelta(days=29),
            "fecha_anomalias": top_day.usage_date if top_day else queries.DEMO["fecha_anomalias"]}


@pytest.mark.parametrize("q", queries.QUERIES, ids=lambda q: q.name)
def test_cassandra_responde_lo_mismo_que_el_lake(spark, sample, q):
    if not sample["serving"]:
        pytest.skip("Cassandra no está disponible")
    cfg = sample["cfg"]
    p = _params(spark, cfg)
    cluster, session = serving.connect(serving._conn(cfg))
    try:
        cols, rows = serving.run_query(session, cfg["serving"]["keyspace"], q, p)
    finally:
        cluster.shutdown()
    got = reference.actual(q.name, cols, rows)
    want = reference.expected(spark, cfg, q.name, p)
    assert reference.same(got, want), f"{q.name}\nCassandra: {got[:5]}\nlake:      {want[:5]}"


def test_recargar_cassandra_no_cambia_nada(spark, sample):
    if not sample["serving"]:
        pytest.skip("Cassandra no está disponible")
    cfg = sample["cfg"]
    before = {t.name: serving.count_rows(cfg, t.name) for t in serving.TABLES}
    run = Run("integracion_recarga", cfg["paths"]["evidence"])
    serving.load_all(spark, cfg, run)
    after = {t.name: serving.count_rows(cfg, t.name) for t in serving.TABLES}
    assert before == after
    assert all(c["ok"] for c in run.checks.values())
