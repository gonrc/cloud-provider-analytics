"""Experimentos: cada uno pone a prueba una decisión con datos.

Requiere haber corrido el pipeline (make pipeline). Escribe sus tablas en
evidence/final/ y trabaja en datalake/_experimentos/, que se puede borrar. Los que
necesitan Cassandra (E7, E8, E9) se saltean si no responde.

  Entrega 2 (se vuelven a correr sobre el pipeline final)
  E1  Duplicados: un archivo reenviado, dentro y fuera de la ventana del watermark.
  E2  El patrón de clase (watermark sobre event time + ventana diaria + append) contra Gold.
  E3  Sensibilidad del umbral de anomalías.
  E4  Archivos y tamaños por zona del Data Lake.
  (E5 pasó a ser E7 y E6 es scripts/idempotencia.py.)

  Entrega final
  E7  Las seis consultas de Cassandra contra la respuesta calculada desde Silver.
  E8  Top-N: el modelo de la entrega 2 (GROUP BY + orden en el cliente) contra la tabla
      query-first, con las filas que lee Cassandra según su propio tracing.
  E9  Carga: por el driver con pandas (entrega 2) contra desde los executors (final).
  E10 La regla costo_negativo: qué atrapa y qué pasaría con Gold si no existiera.
  E11 Anomalías sin mirar el futuro: el score con solo la historia anterior a cada día.

Uso: python scripts/experimentos.py [E1 E7 ...]
"""
import copy
import csv
import re
import shutil
import statistics
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cpa import queries, reference, serving, silver, streaming  # noqa: E402
from cpa.config import load_settings  # noqa: E402
from cpa.runlog import Run  # noqa: E402
from cpa.schemas import USAGE_EVENTS  # noqa: E402
from cpa.spark import get_spark  # noqa: E402

CFG = load_settings()
P = CFG["paths"]
EV = Path(P["evidence_out"])
EXP = Path(P["landing"]).parent / "_experimentos"
EXP_KS = "cloud_analytics_exp"


def save(rows: list[dict], name: str) -> None:
    EV.mkdir(parents=True, exist_ok=True)
    fields = list(dict.fromkeys(k for r in rows for k in r))
    with (EV / name).open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)
    print(f"\n{name}")
    for r in rows:
        print("  ", r)


def cfg_for(base: Path, late_threshold: str) -> dict:
    cfg = copy.deepcopy(CFG)
    cfg["paths"].update(landing=str(base / "landing"), bronze=str(base / "bronze"), silver=str(base / "silver"),
                        quarantine=str(base / "quarantine"), checkpoints=str(base / "chk"))
    cfg["streaming"]["late_threshold"] = late_threshold
    return cfg


# ---------------------------------------------------------------- entrega 2

def e1_duplicados(spark) -> None:
    """Hipótesis: un archivo reenviado se descarta en streaming si llega dentro de la ventana
    del watermark (1 hora de llegada), y si llega más tarde lo atrapa la regla de unicidad de Silver."""
    rows = []
    for escenario, delay in (("reenvío dentro de la ventana (1 hour)", "1 hour"),
                             ("reenvío fuera de la ventana (simulado con 1 second)", "1 second")):
        base = EXP / ("dup_" + delay.replace(" ", ""))
        shutil.rmtree(base, ignore_errors=True)
        src = Path(P["landing"]) / "usage_events_stream"
        dst = base / "landing" / "usage_events_stream"
        dst.mkdir(parents=True)
        for f in sorted(src.glob("*.jsonl")):
            shutil.copy(f, dst / f.name)
        # El reenvío es el archivo más nuevo: Structured Streaming lo toma en el último lote.
        shutil.copy(src / "events_part_0000.jsonl", dst / "events_part_0000_reenvio.jsonl")
        cfg = cfg_for(base, delay)
        # Silver necesita los maestros: se copian los de la corrida real.
        for t in ("resources", "customers_orgs"):
            shutil.copytree(Path(P["silver"]) / t, base / "silver" / t)
        run = Run("exp_duplicados", P["evidence"])
        lotes, progreso = streaming.run_stream(spark, cfg, run, speed=False, serving_on=False, checkpoint_name="dup")
        descartados = sum((p["duplicados_descartados"] or 0) for p in progreso)
        bronze_rows = spark.read.parquet(cfg["paths"]["bronze"] + "/usage_events").count()
        silver.build_events(spark, cfg, run).unpersist()
        q = run.counts["silver.usage_events"]["quarantine_por_regla"].get("event_id_duplicado", 0)
        rows.append({"escenario": escenario, "eventos_en_landing": 43200 + 360, "lotes": len([x for x in lotes if x["filas_bronze"]]),
                     "descartados_por_dedupe_streaming": descartados, "filas_en_bronze": bronze_rows,
                     "duplicados_en_quarantine_silver": q, "filas_en_silver": run.counts["silver.usage_events"]["silver"]})
    save(rows, "exp_e1_duplicados.csv")


def e2_patron_de_clase(spark) -> None:
    """Hipótesis: con watermark sobre event time, ventana diaria y append, el Gold en streaming
    pierde casi todo, porque cada archivo trae los 60 días."""
    real_cost = spark.read.parquet(P["silver"] + "/usage_events").agg(F.sum("cost_usd_increment")).first()[0]
    real_rows = spark.read.parquet(P["gold"] + "/finops/org_daily_usage_by_service").count()
    valid = spark.read.parquet(P["silver"] + "/usage_events").count()
    rows = []
    for delay in ("1 hour", "7 days"):
        base = EXP / ("canon_" + delay.replace(" ", ""))
        shutil.rmtree(base, ignore_errors=True)
        agg = (
            spark.readStream.schema(USAGE_EVENTS).option("maxFilesPerTrigger", CFG["streaming"]["max_files_per_trigger"])
            .json(P["landing"] + "/usage_events_stream")
            .filter(F.col("cost_usd_increment") >= CFG["quality"]["min_cost_usd"])
            .withWatermark("timestamp", delay)
            .groupBy(F.window("timestamp", "1 day"), "org_id", "service")
            .agg(F.sum("cost_usd_increment").alias("daily_cost_usd"), F.count("*").alias("events"))
        )
        q = (agg.writeStream.format("parquet").outputMode("append")
             .option("path", str(base / "out")).option("checkpointLocation", str(base / "chk"))
             .trigger(availableNow=True).start())
        q.awaitTermination()
        dropped = sum(((p.get("stateOperators") or [{}])[0].get("numRowsDroppedByWatermark") or 0) for p in q.recentProgress)
        out = spark.read.parquet(str(base / "out"))
        n, cost, ev = out.count(), out.agg(F.sum("daily_cost_usd")).first()[0] or 0.0, out.agg(F.sum("events")).first()[0] or 0
        rows.append({"configuracion": f"watermark {delay} sobre timestamp + ventana de 1 día + append",
                     "filas_gold": n, "filas_gold_lambda": real_rows, "eventos_contados": ev, "eventos_validos": valid,
                     "pct_eventos_perdidos": round(100 * (1 - ev / valid), 1),
                     "costo_usd": round(cost, 2), "costo_usd_lambda": round(real_cost, 2),
                     "descartados_por_watermark": dropped})
    save(rows, "exp_e2_patron_de_clase.csv")


def e3_umbral_anomalias(spark) -> None:
    """Hipótesis: con historia propia por organización y servicio, el umbral de 3,5 marca
    pocos días y el resultado no es muy sensible a moverlo medio punto."""
    a = spark.read.parquet(P["gold"] + "/finops/cost_anomaly_mart")
    total = a.count()
    rows = []
    for t in (2.5, 3.0, 3.5, 4.0, 5.0):
        n = a.filter(F.col("anomaly_score") > t).count()
        rows.append({"umbral_z": t, "dias_marcados": n, "pct_del_total": round(100 * n / total, 2),
                     "organizaciones": a.filter(F.col("anomaly_score") > t).select("org_id").distinct().count()})
    # Alternativa: línea base por servicio entre todas las organizaciones, sin historia propia.
    d = a.withColumn("lc", F.log1p(F.greatest("daily_cost_usd", F.lit(0.0))))
    med = d.groupBy("service").agg(F.percentile_approx("lc", 0.5, 10000).alias("m"))
    d = d.join(med, "service").withColumn("dev", F.abs(F.col("lc") - F.col("m")))
    mad = d.groupBy("service").agg(F.percentile_approx("dev", 0.5, 10000).alias("mad"))
    d = d.join(mad, "service").withColumn("z", 0.6745 * (F.col("lc") - F.col("m")) / F.col("mad"))
    n_cross = d.filter("z > 3.5").count()
    both = d.filter("z > 3.5 and is_anomaly").count()
    rows.append({"umbral_z": "3.5 con línea base por servicio (todas las organizaciones)", "dias_marcados": n_cross,
                 "pct_del_total": round(100 * n_cross / total, 2), "organizaciones": f"coinciden con la elegida: {both}"})
    save(rows, "exp_e3_umbral_anomalias.csv")
    top = (a.filter("is_anomaly").orderBy(F.desc("anomaly_score"))
           .select("org_id", "usage_date", "service", "daily_cost_usd", "baseline_daily_cost_usd", "anomaly_score", "history_days")
           .limit(10).collect())
    save([r.asDict() for r in top], "anomalias_top10.csv")


def e4_archivos_por_zona(spark) -> None:
    rows = []
    for zone in ("bronze", "silver", "gold", "quarantine"):
        root = Path(P[zone])
        by_table = {}
        for f in root.rglob("*.parquet"):
            rel = f.relative_to(root).parts
            table = "/".join(x for x in rel[:-1] if "=" not in x)
            t = by_table.setdefault(table, {"archivos": 0, "bytes": 0, "particiones": set()})
            t["archivos"] += 1
            t["bytes"] += f.stat().st_size
            t["particiones"].add(f.parent)
        for table, t in sorted(by_table.items()):
            rows.append({"zona": zone, "tabla": table, "particiones": len(t["particiones"]), "archivos": t["archivos"],
                         "mb": round(t["bytes"] / 1e6, 2), "kb_por_archivo": round(t["bytes"] / t["archivos"] / 1024, 1)})
    save(rows, "exp_e4_archivos_por_zona.csv")


# ---------------------------------------------------------------- entrega final

def _session(ks: str | None = None):
    cluster, session = serving.connect(serving._conn(CFG))
    if ks:
        session.set_keyspace(ks)
    return cluster, session


def _trace(session, stmt, params) -> dict:
    """Ejecuta con tracing y devuelve lo que Cassandra dice que leyó."""
    rs = session.execute(stmt, params, trace=True)
    rows = list(rs)
    tr = rs.get_query_trace(max_wait_sec=10)
    events = [e.description for e in tr.events]
    live = sum(int(m.group(1)) for d in events for m in [re.search(r"Read (\d+) live rows", d)] if m)
    tomb = sum(int(m.group(1)) for d in events for m in [re.search(r"and (\d+) tombstone", d)] if m)
    return {"rows": rows, "filas_leidas": live, "tombstones_leidos": tomb,
            "microsegundos_en_cassandra": int(tr.duration.total_seconds() * 1e6) if tr.duration else None}


def _latency_ms(session, stmt, params, n: int = 50) -> float:
    times = []
    for _ in range(n):
        t0 = time.perf_counter()
        list(session.execute(stmt, params))
        times.append((time.perf_counter() - t0) * 1000)
    return round(statistics.median(times), 2)


def e7_serving_vs_lake(spark) -> None:
    """Hipótesis: cada consulta devuelve, tal cual sale de Cassandra y en el mismo orden, lo
    que se calcula desde Silver sin pasar por los marts."""
    ks = CFG["serving"]["keyspace"]
    cluster, session = _session()
    rows = []
    try:
        for q in queries.QUERIES:
            stmt = session.prepare(queries.statement(q, ks))
            t = _trace(session, stmt, queries.params(q))
            cols = list(t["rows"][0]._fields) if t["rows"] else []
            got = reference.actual(q.name, cols, t["rows"]) if t["rows"] else []
            want = reference.expected(spark, CFG, q.name, queries.DEMO)
            rows.append({"consulta": q.name, "tabla": q.table, "usuario": q.user,
                         "filas_cassandra": len(got), "filas_lake": len(want),
                         "coinciden_valores_y_orden": reference.same(got, want),
                         "filas_leidas_por_cassandra": t["filas_leidas"],
                         "latencia_mediana_ms": _latency_ms(session, stmt, queries.params(q))})
    finally:
        cluster.shutdown()
    save(rows, "exp_e7_serving_vs_lake.csv")


def _exp_keyspace(session) -> None:
    session.execute(f"CREATE KEYSPACE IF NOT EXISTS {EXP_KS} WITH replication = "
                    "{'class': 'SimpleStrategy', 'replication_factor': 1}")
    session.execute(f"""CREATE TABLE IF NOT EXISTS {EXP_KS}.org_service_daily_cost (
        org_id text, service text, usage_date date, daily_cost_usd double, run_id text, loaded_at timestamp,
        PRIMARY KEY ((org_id), service, usage_date)) WITH CLUSTERING ORDER BY (service ASC, usage_date DESC)""")


def e8_top_n_v1_vs_v2(spark) -> None:
    """Hipótesis: la tabla de la entrega 2 obliga a Cassandra a leer cada día de cada servicio
    y al cliente a ordenar; la tabla query-first lee N filas y las devuelve en orden."""
    p = queries.DEMO
    cluster, session = _session()
    try:
        _exp_keyspace(session)
        v1_table = serving.Table("org_service_daily_cost", "finops/org_daily_usage_by_service",
                                 ("org_id", "service", "usage_date", "daily_cost_usd", "run_id"), key=("org_id",))
        cfg = copy.deepcopy(CFG)
        cfg["serving"]["keyspace"] = EXP_KS
        serving.load_table(spark, cfg, Run("exp_e8", P["evidence"]), v1_table)

        v1 = session.prepare(
            f"SELECT service, SUM(daily_cost_usd) AS cost FROM {EXP_KS}.org_service_daily_cost WHERE org_id = ? "
            "AND service IN ('analytics','compute','database','genai','networking','storage') AND usage_date >= ? "
            "AND usage_date <= ? GROUP BY service")
        v1_params = (p["org_id"], p["desde_14d"], p["as_of"])
        t1 = _trace(session, v1, v1_params)
        t0 = time.perf_counter()
        top_v1 = sorted(((r.service, r.cost) for r in t1["rows"]), key=lambda x: -x[1])[:p["top_n"]]
        client_ms = (time.perf_counter() - t0) * 1000

        q2 = queries.BY_NAME["q2"]
        v2 = session.prepare(queries.statement(q2, CFG["serving"]["keyspace"]))
        t2 = _trace(session, v2, queries.params(q2))
        top_v2 = [(r.service, r.window_cost_usd) for r in t2["rows"]]
        same = [s for s, _ in top_v1] == [s for s, _ in top_v2] and all(
            abs(a - b) < 0.01 for (_, a), (_, b) in zip(top_v1, top_v2))
        rows = [
            {"modelo": "entrega 2: org_service_daily_cost, IN + GROUP BY", "filas_leidas_por_cassandra": t1["filas_leidas"],
             "tombstones_leidos": t1["tombstones_leidos"], "filas_devueltas": len(t1["rows"]),
             "trabajo_en_el_cliente": f"ordenar {len(t1['rows'])} sumas y cortar en {p['top_n']}",
             "ms_en_el_cliente": round(client_ms, 3), "latencia_mediana_ms": _latency_ms(session, v1, v1_params),
             "top_n": " > ".join(s for s, _ in top_v1)},
            {"modelo": "final: org_top_services_14d, ranking precalculado", "filas_leidas_por_cassandra": t2["filas_leidas"],
             "tombstones_leidos": t2["tombstones_leidos"], "filas_devueltas": len(t2["rows"]),
             "trabajo_en_el_cliente": "ninguno", "ms_en_el_cliente": 0.0,
             "latencia_mediana_ms": _latency_ms(session, v2, queries.params(q2)),
             "top_n": " > ".join(s for s, _ in top_v2)},
        ]
        for r in rows:
            r["mismo_top_n"] = same
    finally:
        cluster.shutdown()
    save(rows, "exp_e8_top_n_v1_vs_v2.csv")


def e9_carga_driver_vs_executors(spark) -> None:
    """Hipótesis: cargar desde los executors no pasa ninguna fila por el driver de Spark y
    tarda lo mismo o menos que juntar el mart en pandas y escribir desde el driver."""
    from datetime import datetime, timezone

    from cassandra.concurrent import execute_concurrent_with_args
    t = serving.BY_NAME["org_daily_usage_by_service"]
    cfg = copy.deepcopy(CFG)
    cfg["serving"]["keyspace"] = EXP_KS
    cluster, session = _session()
    rows = []
    try:
        _exp_keyspace(session)
        for stmt in serving.schema_statements(EXP_KS):
            if "org_daily_usage_by_service" in stmt or stmt.startswith("CREATE KEYSPACE"):
                session.execute(stmt)
        gold_df = spark.read.parquet(P["gold"] + "/" + t.mart)

        def old_value(col, v):
            # Lo que hacía serving.py en la entrega 2: pandas trae NaN para los nulos y
            # floats para los enteros con nulos.
            if isinstance(v, float) and v != v:
                return None
            return int(v) if col in ("events", "late_events", "genai_tokens") and v is not None else v

        # Entrega 2: toPandas en el driver y escritura desde el driver.
        session.execute(f"TRUNCATE {EXP_KS}.{t.name}")
        t0 = time.time()
        pdf = gold_df.select(*t.columns).toPandas()
        ins = session.prepare(serving.insert_cql(EXP_KS, t))
        now = datetime.now(timezone.utc)
        params = [tuple(old_value(c, v) for c, v in zip(t.columns, r)) + (now,) for r in pdf.itertuples(index=False)]
        errors = sum(0 if ok else 1 for ok, _ in execute_concurrent_with_args(session, ins, params, concurrency=64,
                                                                              raise_on_first_error=False))
        rows.append({"camino": "entrega 2: toPandas + escritura desde el driver", "filas": len(pdf),
                     "filas_por_el_driver": len(pdf), "tareas_que_escriben": 1, "segundos": round(time.time() - t0, 1),
                     "errores": errors})

        # Final: mapPartitions en los executors.
        session.execute(f"TRUNCATE {EXP_KS}.{t.name}")
        run = Run("exp_e9", P["evidence"])
        t0 = time.time()
        n = serving.load_table(spark, cfg, run, t)
        c = run.counts[f"serving.{t.name}"]
        rows.append({"camino": "final: mapPartitions en los executors", "filas": n, "filas_por_el_driver": 0,
                     "tareas_que_escriben": c["tareas"], "segundos": round(time.time() - t0, 1), "errores": c["errores"]})
    finally:
        cluster.shutdown()
    save(rows, "exp_e9_carga_driver_vs_executors.csv")


def e10_regla_costo_negativo(spark) -> None:
    """Hipótesis: los eventos con costo menor a -0,01 no son créditos sino errores: traen
    consumo positivo, y sumarlos dejaría días de Gold con costo negativo."""
    q = spark.read.parquet(P["quarantine"] + "/usage_events").filter(F.col("dq_rule") == "costo_negativo")
    rec = q.select(
        F.get_json_object("record", "$.org_id").alias("org_id"),
        F.col("event_date").alias("usage_date"),
        F.lower(F.trim(F.get_json_object("record", "$.service"))).alias("service"),
        F.get_json_object("record", "$.metric").alias("metric"),
        F.get_json_object("record", "$.cost_usd_increment").cast("double").alias("cost"),
        F.get_json_object("record", "$.value").cast("double").alias("value"),
    ).cache()
    gold_df = spark.read.parquet(P["gold"] + "/finops/org_daily_usage_by_service")
    total_cost = gold_df.agg(F.sum("daily_cost_usd")).first()[0]
    neg = rec.groupBy("org_id", "usage_date", "service").agg(F.sum("cost").alias("neg_cost"), F.count("*").alias("n"))
    joined = neg.join(gold_df, ["org_id", "usage_date", "service"], "left") \
        .withColumn("with_rule", F.coalesce("daily_cost_usd", F.lit(0.0))) \
        .withColumn("without_rule", F.col("with_rule") + F.col("neg_cost"))
    a = spark.read.parquet(P["gold"] + "/finops/cost_anomaly_mart").select("org_id", "usage_date", "service", "is_anomaly")
    s = rec.agg(F.count("*").alias("n"), F.sum("cost").alias("sum"), F.min("cost").alias("min"),
                F.expr("percentile(cost, 0.5)").alias("med"), F.sum((F.col("value") > 0).cast("int")).alias("pos"),
                F.sum(F.col("value").isNull().cast("int")).alias("null_value"), F.countDistinct("org_id").alias("orgs"),
                F.countDistinct("service").alias("services"), F.countDistinct("metric").alias("metrics"),
                F.countDistinct("usage_date").alias("days")).first()
    metrics = [
        ("eventos con costo menor a -0,01", s["n"]),
        ("costo total de esos eventos (USD)", round(s["sum"], 2)),
        ("porcentaje del costo válido de Gold", round(100 * abs(s["sum"]) / total_cost, 2)),
        ("costo mínimo / mediana (USD)", f"{round(s['min'], 4)} / {round(s['med'], 4)}"),
        ("eventos con consumo (value) positivo", s["pos"]),
        ("eventos sin value", s["null_value"]),
        ("organizaciones / servicios / métricas / días", f"{s['orgs']} / {s['services']} / {s['metrics']} / {s['days']}"),
        ("filas de Gold (org × día × servicio) que cambiarían", joined.count()),
        ("filas de Gold que quedarían con costo negativo", joined.filter("without_rule < 0").count()),
        ("de esas, días hoy marcados como anomalía", joined.join(a, ["org_id", "usage_date", "service"])
         .filter("is_anomaly").count()),
    ]
    save([{"medida": k, "valor": v} for k, v in metrics], "exp_e10_regla_costo_negativo.csv")
    rec.unpersist()


def e11_anomalias_sin_futuro(spark) -> None:
    """Hipótesis: el score con la historia completa (incluye días posteriores) marca casi lo
    mismo que un score que solo mira los días anteriores, que es lo que vería FinOps en
    producción. Mide cuánto del resultado depende de mirar el futuro."""
    a_cfg = CFG["anomaly"]
    keys = ["org_id", "service", "usage_date"]
    x = (spark.read.parquet(P["gold"] + "/finops/cost_anomaly_mart")
         .select(*keys, "daily_cost_usd", "is_anomaly", "anomaly_score")
         .withColumn("lc", F.log1p(F.greatest("daily_cost_usd", F.lit(0.0)))))
    past = x.select("org_id", "service", F.col("usage_date").alias("d_past"), F.col("lc").alias("lc_past"))
    pairs = x.select(*keys, "lc").join(past, ["org_id", "service"]).filter(F.col("d_past") < F.col("usage_date"))
    med = pairs.groupBy(*keys).agg(F.percentile_approx("lc_past", 0.5, 10000).alias("m"), F.count("*").alias("h"))
    mad = (pairs.join(med, keys).withColumn("dev", F.abs(F.col("lc_past") - F.col("m")))
           .groupBy(*keys).agg(F.percentile_approx("dev", 0.5, 10000).alias("mad")))
    online = (x.join(med, keys).join(mad, keys)
              .withColumn("z_online", F.when((F.col("h") >= a_cfg["min_days"]) & (F.col("mad") > 0),
                                             0.6745 * (F.col("lc") - F.col("m")) / F.col("mad")))
              .withColumn("online_flag", F.coalesce(F.col("z_online") > a_cfg["z_threshold"], F.lit(False)))).cache()
    scorable = online.filter(F.col("z_online").isNotNull())
    full_flags = x.filter("is_anomaly").count()
    s = scorable.agg(F.count("*").alias("dias"), F.sum(F.col("is_anomaly").cast("int")).alias("full"),
                     F.sum(F.col("online_flag").cast("int")).alias("online"),
                     F.sum((F.col("is_anomaly") & F.col("online_flag")).cast("int")).alias("both")).first()
    rows = [
        {"medida": "días marcados con la historia completa (mart actual)", "valor": full_flags},
        {"medida": "días con al menos 14 días de historia anterior (evaluables sin futuro)", "valor": s["dias"]},
        {"medida": "de esos, marcados con la historia completa", "valor": s["full"]},
        {"medida": "de esos, marcados solo con la historia anterior", "valor": s["online"]},
        {"medida": "marcados por los dos", "valor": s["both"]},
        {"medida": "coincidencia sobre los marcados con historia completa (%)",
         "valor": round(100 * s["both"] / s["full"], 1) if s["full"] else None},
    ]
    save(rows, "exp_e11_anomalias_sin_futuro.csv")
    online.unpersist()


EXPERIMENTS = {"E1": e1_duplicados, "E2": e2_patron_de_clase, "E3": e3_umbral_anomalias, "E4": e4_archivos_por_zona,
               "E7": e7_serving_vs_lake, "E8": e8_top_n_v1_vs_v2, "E9": e9_carga_driver_vs_executors,
               "E10": e10_regla_costo_negativo, "E11": e11_anomalias_sin_futuro}
NEEDS_CASSANDRA = {"E7", "E8", "E9"}

if __name__ == "__main__":
    wanted = sys.argv[1:] or list(EXPERIMENTS)
    spark = get_spark(CFG)
    cassandra = serving.available(CFG)
    for k in wanted:
        if k in NEEDS_CASSANDRA and not cassandra:
            print(f"\n=== {k}: Cassandra no responde, se saltea")
            continue
        doc = EXPERIMENTS[k].__doc__
        print(f"\n=== {k}: {doc.strip().splitlines()[0] if doc else k}")
        EXPERIMENTS[k](spark)
    spark.stop()
