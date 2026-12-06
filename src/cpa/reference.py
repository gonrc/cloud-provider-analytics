"""Respuestas de referencia: lo que cada consulta tendría que devolver, calculado desde Silver.

No pasa por los marts de Gold (salvo en anomalías, donde el score no tiene otra fuente):
si un mart, la carga o el modelo de Cassandra tuvieran un error, la comparación lo
muestra. También compara el orden: Cassandra tiene que devolver las filas ya ordenadas.
Lo usan el test de integración y el experimento E7.
"""
from datetime import timedelta

from pyspark.sql import functions as F

# Columnas de cada consulta que se comparan, en el orden de la tupla.
PICK = {
    "q1": ("usage_date", "service", "daily_cost_usd", "events"),
    "q2": ("cost_rank", "service", "window_cost_usd"),
    "q3": ("ticket_date", "tickets", "sla_breached"),
    "q4": ("month", "invoices", "revenue_usd"),
    "q5": ("usage_date", "genai_tokens", "estimated_token_cost_usd"),
    "q6": ("org_id", "service", "anomaly_score"),
}


def _py(v):
    # El driver de Cassandra devuelve las fechas como cassandra.util.Date.
    return v.date() if type(v).__name__ == "Date" and hasattr(v, "date") else v


def actual(name: str, columns: list[str], rows: list) -> list[tuple]:
    idx = [columns.index(c) for c in PICK[name]]
    return [tuple(_py(r[i]) for i in idx) for r in rows]


def same(a: list[tuple], b: list[tuple], tol: float = 0.01) -> bool:
    if len(a) != len(b):
        return False
    for x, y in zip(a, b):
        for u, v in zip(x, y):
            if isinstance(u, float) or isinstance(v, float):
                if u is None or v is None or abs(u - v) > tol:
                    if not (u is None and v is None):
                        return False
            elif u != v:
                return False
    return True


def _read(spark, cfg, zone: str, table: str):
    return spark.read.parquet(f"{cfg['paths'][zone]}/{table}")


def _desc(day):
    return -day.toordinal()


def expected(spark, cfg: dict, name: str, p: dict) -> list[tuple]:
    return {"q1": _q1, "q2": _q2, "q3": _q3, "q4": _q4, "q5": _q5, "q6": _q6}[name](spark, cfg, p)


def _q1(spark, cfg, p):
    e = _read(spark, cfg, "silver", "usage_events").filter(
        (F.col("org_id") == p["org_id"]) & F.col("event_date").between(p["desde"], p["hasta"]))
    rows = e.groupBy("event_date", "service").agg(F.sum("cost_usd_increment").alias("c"), F.count("*").alias("n")).collect()
    return sorted(((r.event_date, r.service, r.c, r.n) for r in rows), key=lambda x: (_desc(x[0]), x[1]))


def _q2(spark, cfg, p):
    n = int(cfg["gold"]["top_services_window_days"])
    lo = p["as_of"] - timedelta(days=n - 1)
    e = _read(spark, cfg, "silver", "usage_events").filter(
        (F.col("org_id") == p["org_id"]) & F.col("event_date").between(lo, p["as_of"]))
    rows = e.groupBy("service").agg(F.sum("cost_usd_increment").alias("c")).collect()
    ranked = sorted(((r.service, r.c) for r in rows), key=lambda x: (-round(x[1], 4), x[0]))[:p["top_n"]]
    return [(i + 1, s, c) for i, (s, c) in enumerate(ranked)]


def _q3(spark, cfg, p):
    t = _read(spark, cfg, "silver", "support_tickets").filter(F.col("created_at").between(p["desde_30d"], p["as_of"]))
    if p["severity"] != "all":
        t = t.filter(F.col("severity") == p["severity"])
    counts = {r.created_at: (r.n, r.b) for r in t.groupBy("created_at").agg(
        F.count("*").alias("n"), F.sum(F.col("sla_breached").cast("int")).alias("b")).collect()}
    days = [p["as_of"] - timedelta(days=i) for i in range((p["as_of"] - p["desde_30d"]).days + 1)]
    return [(day, *counts.get(day, (0, 0))) for day in days]


def _q4(spark, cfg, p):
    b = _read(spark, cfg, "silver", "billing_monthly").filter(F.col("org_id") == p["org_id"])
    out = {r.month: (r.n, r.rev) for r in b.groupBy("month").agg(
        F.count("*").alias("n"), F.sum("revenue_usd").alias("rev")).collect()}
    try:
        q = _read(spark, cfg, "quarantine", "billing_monthly_silver")
        for r in q.filter(F.get_json_object("record", "$.org_id") == p["org_id"]).select(
                F.col("month").cast("date").alias("month")).distinct().collect():
            out.setdefault(r.month, (0, None))
    except Exception:
        pass
    return sorted(((m, n, rev) for m, (n, rev) in out.items()), key=lambda x: _desc(x[0]))


def _q5(spark, cfg, p):
    price = float(cfg["genai"]["price_usd_per_million_tokens"])
    e = _read(spark, cfg, "silver", "usage_events").filter(
        (F.col("org_id") == p["org_id"]) & (F.col("service") == "genai") & F.col("event_date").between(p["desde_14d"], p["as_of"]))
    rows = e.groupBy("event_date").agg(F.sum("genai_tokens").alias("t")).collect()
    return sorted(((r.event_date, r.t, None if r.t is None else r.t * price / 1e6) for r in rows), key=lambda x: _desc(x[0]))


def _q6(spark, cfg, p):
    a = _read(spark, cfg, "gold", "finops/cost_anomaly_mart").filter(
        F.col("is_anomaly") & (F.col("usage_date") == F.lit(p["fecha_anomalias"])))
    return sorted(((r.org_id, r.service, r.anomaly_score) for r in a.collect()), key=lambda x: (-x[2], x[0], x[1]))
