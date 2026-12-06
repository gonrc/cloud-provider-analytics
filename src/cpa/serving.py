"""Serving: Cassandra como producto del diseño de consultas.

Cada tabla de cql/schema.cql existe para una consulta de cpa/queries.py (D-14). Spark
deja la respuesta calculada en Gold (sumas, ventanas de 14 días, rankings, scores) y
Cassandra solo la devuelve: ninguna consulta agrupa, ordena ni filtra en el cliente.

Carga (D-18): desde los executors de Spark, sin pasar por el driver. Spark agrupa las
filas por la clave de partición de Cassandra y cada tarea abre su propia sesión con el
driver de Python de Cassandra (el conector de Spark no tiene versión para Spark 4, D-02)
y escribe con sentencias preparadas en paralelo. Al driver de Spark solo vuelve un
resumen por tarea: filas escritas y errores. Ningún mart pasa por pandas.

Idempotencia: Cassandra escribe por clave primaria, así que recargar pisa. Las tablas
cuyo clustering es un valor calculado (el ranking del top-N, el score de anomalías) se
reemplazan por partición lógica: primero un DELETE de cada (org_id, as_of_date) o de
cada fecha, después los INSERT. Los dos van con el timestamp de escritura fijado por la
carga (USING TIMESTAMP t para el borrado y t + 1 para las filas nuevas), así que el
borrado nunca tapa una fila nueva aunque las tareas terminen en cualquier orden.

Uso:
  python -m cpa.serving             crea keyspace y tablas y carga los seis marts
  python -m cpa.serving --consultas además corre las consultas y guarda la salida
"""
import argparse
import itertools
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from cpa import queries
from cpa.config import ROOT, load_settings
from cpa.runlog import Run


@dataclass(frozen=True)
class Table:
    name: str
    mart: str                       # ruta del mart dentro de Gold
    columns: tuple[str, ...]        # columnas que se cargan, en el orden del INSERT
    key: tuple[str, ...]            # clave de partición en Cassandra
    replace_by: tuple[str, ...] = ()  # si no está vacío, cada valor se reemplaza entero
    where: str | None = None        # filtro sobre el mart (por ejemplo, solo anomalías)
    date_col: str | None = None     # columna de fecha, para la carga parcial de la capa speed


TABLES = (
    Table("org_daily_usage_by_service", "finops/org_daily_usage_by_service",
          ("org_id", "usage_date", "service", "daily_cost_usd", "requests", "cpu_hours", "storage_gb_hours",
           "genai_tokens", "carbon_kg", "events", "late_events", "plan_tier", "industry", "run_id"),
          key=("org_id",), date_col="usage_date"),
    Table("org_top_services_14d", "finops/org_top_services_14d",
          ("org_id", "as_of_date", "cost_rank", "service", "window_cost_usd", "share_of_org_cost",
           "org_window_cost_usd", "days_with_usage", "window_start", "window_days", "window_complete", "run_id"),
          key=("org_id",), replace_by=("org_id", "as_of_date")),
    Table("support_daily_tickets", "support/tickets_daily_by_severity",
          ("severity", "ticket_date", "tickets", "sla_breached", "sla_breach_rate", "open_tickets", "csat_avg",
           "csat_responses", "avg_resolution_days", "run_id"),
          key=("severity",)),
    Table("revenue_by_org_month", "finops/revenue_by_org_month",
          ("org_id", "month", "invoices", "invoices_in_quarantine", "currencies", "subtotal_usd", "credits_usd",
           "taxes_usd", "revenue_usd", "fx_forced_invoices", "plan_tier", "industry", "run_id"),
          key=("org_id",)),
    Table("genai_tokens_by_org_date", "product/genai_tokens_by_org_date",
          ("org_id", "usage_date", "genai_tokens", "estimated_token_cost_usd", "price_usd_per_million_tokens",
           "cost_usd", "requests", "events", "run_id"),
          key=("org_id",)),
    Table("cost_anomalies_by_date", "finops/cost_anomaly_mart",
          ("usage_date", "anomaly_score", "org_id", "service", "daily_cost_usd", "baseline_daily_cost_usd",
           "history_days", "z_threshold", "plan_tier", "industry", "run_id"),
          key=("usage_date",), replace_by=("usage_date",), where="is_anomaly"),
)
BY_NAME = {t.name: t for t in TABLES}


# ------------------------------------------------------------------ conexión y esquema

def _conn(cfg: dict) -> dict:
    s = cfg["serving"]
    return {"host": s["host"], "port": int(s["port"])}


def connect(conn: dict):
    """Devuelve (cluster, session). Se llama en el driver y en cada tarea de los executors."""
    from cassandra.cluster import Cluster
    cluster = Cluster([conn["host"]], port=conn["port"], connect_timeout=10)
    return cluster, cluster.connect()


def available(cfg: dict) -> bool:
    try:
        cluster, session = connect(_conn(cfg))
        session.execute("SELECT release_version FROM system.local")
        cluster.shutdown()
        return True
    except Exception:
        return False


def schema_statements(ks: str = "cloud_analytics", replication_factor: int = 1) -> list[str]:
    """Las sentencias de cql/schema.cql, con el keyspace y el factor de replicación de la config."""
    text = (ROOT / "cql" / "schema.cql").read_text(encoding="utf-8")
    body = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    body = re.sub(r"\bcloud_analytics\b", ks, body)
    body = body.replace("'replication_factor': 1", f"'replication_factor': {int(replication_factor)}")
    return [s.strip() for s in body.split(";") if s.strip()]


def ensure_schema(cfg: dict) -> None:
    s = cfg["serving"]
    cluster, session = connect(_conn(cfg))
    try:
        for stmt in schema_statements(s["keyspace"], s.get("replication_factor", 1)):
            session.execute(stmt)
    finally:
        cluster.shutdown()


# ------------------------------------------------------------------ escritura desde los executors

def insert_cql(ks: str, t: Table, ts: int | None = None) -> str:
    cols = list(t.columns) + ["loaded_at"]
    using = f" USING TIMESTAMP {ts}" if ts is not None else ""
    return f"INSERT INTO {ks}.{t.name} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))}){using}"


def delete_cql(ks: str, t: Table, ts: int) -> str:
    where = " AND ".join(f"{c} = ?" for c in t.replace_by)
    return f"DELETE FROM {ks}.{t.name} USING TIMESTAMP {ts} WHERE {where}"


def _execute_concurrent(session, stmt, params: list, concurrency: int):
    from cassandra.concurrent import execute_concurrent_with_args
    return execute_concurrent_with_args(session, stmt, params, concurrency=concurrency, raise_on_first_error=False)


def make_writer(conn: dict, cql: str, extra: tuple = (), concurrency: int = 64, chunk: int = 2000,
                connect_fn=connect, execute_fn=_execute_concurrent):
    """Función para mapPartitions: escribe las filas de una tarea y devuelve un resumen.

    Corre en el executor. Abre una sesión por tarea, prepara la sentencia una vez y la
    ejecuta en tandas de `chunk` filas con `concurrency` escrituras en vuelo. Cada fila
    se completa con `extra` (por ejemplo, loaded_at). Lo único que vuelve al driver de
    Spark es (filas, errores, primer error).
    """
    def write(rows):
        rows = iter(rows)
        first = next(rows, None)
        if first is None:
            yield (0, 0, None)
            return
        cluster, session = connect_fn(conn)
        n = errors = 0
        first_error = None
        try:
            stmt = session.prepare(cql)
            pending = itertools.chain([first], rows)
            while True:
                params = [tuple(r) + tuple(extra) for r in itertools.islice(pending, chunk)]
                if not params:
                    break
                for ok, result in execute_fn(session, stmt, params, concurrency):
                    if not ok:
                        errors += 1
                        first_error = first_error or repr(result)
                n += len(params)
        finally:
            cluster.shutdown()
        yield (n, errors, first_error)
    return write


def _total(stats: list[tuple]) -> tuple[int, int, str | None]:
    return (sum(s[0] for s in stats), sum(s[1] for s in stats), next((s[2] for s in stats if s[2]), None))


def load_table(spark, cfg: dict, run: Run, t: Table, dates: list | None = None) -> int:
    """Carga un mart en su tabla. Con `dates`, solo esas fechas (capa speed)."""
    from pyspark.sql import functions as F

    s = cfg["serving"]
    ks, conn, conc = s["keyspace"], _conn(cfg), int(s.get("write_concurrency", 64))
    parts = int(cfg["spark"]["shuffle_partitions"])
    mart = spark.read.parquet(f"{cfg['paths']['gold']}/{t.mart}")
    if dates is not None:
        mart = mart.filter(F.col(t.date_col).isin(dates))

    t0 = time.time()
    ts, replaced, del_errors, del_first = None, 0, 0, None
    if t.replace_by:
        # Microsegundos, como los timestamps de escritura de Cassandra. El borrado va con ts y
        # las filas nuevas con ts + 1: el borrado tapa lo cargado antes y nunca lo de esta carga.
        ts = time.time_ns() // 1000
        keys = mart.select(*t.replace_by).distinct().repartition(parts, *t.replace_by)
        stats = keys.rdd.mapPartitions(make_writer(conn, delete_cql(ks, t, ts), concurrency=conc)).collect()
        replaced, del_errors, del_first = _total(stats)
        ts += 1

    rows = (mart.filter(t.where) if t.where else mart).select(*t.columns)
    # Cada partición de Cassandra queda en una sola tarea de Spark.
    rows = rows.repartition(parts, *t.key)
    loaded_at = datetime.now(timezone.utc)
    stats = rows.rdd.mapPartitions(make_writer(conn, insert_cql(ks, t, ts), extra=(loaded_at,), concurrency=conc)).collect()
    n, errors, first = _total(stats)
    errors += del_errors
    secs = round(time.time() - t0, 1)

    run.count(f"serving.{t.name}", filas=n, particiones_reemplazadas=replaced if t.replace_by else None,
              tareas=len(stats), errores=errors, segundos=secs, filas_por_el_driver=0,
              fechas=len(dates) if dates is not None else None)
    run.check(f"serving.{t.name}.carga_sin_errores", errors == 0,
              f"{n} filas en {len(stats)} tareas, {errors} errores" + (f": {first or del_first}" if errors else ""))
    return n


def load_daily(spark, cfg: dict, run: Run, dates: list | None = None) -> int:
    """Capa speed: upsert de las fechas que tocó el micro-lote en la tabla de la consulta 1."""
    return load_table(spark, cfg, run, BY_NAME["org_daily_usage_by_service"], dates)


def count_rows(cfg: dict, table: str) -> int:
    """Control de carga: recorre toda la tabla. No es una consulta de consumo."""
    cluster, session = connect(_conn(cfg))
    try:
        return session.execute(f"SELECT COUNT(*) FROM {cfg['serving']['keyspace']}.{table}").one()[0]
    finally:
        cluster.shutdown()


def load_all(spark, cfg: dict, run: Run) -> dict:
    """Carga los seis marts y controla que cada tabla tenga las filas que tiene su mart."""
    ensure_schema(cfg)
    loaded = {}
    for t in TABLES:
        loaded[t.name] = load_table(spark, cfg, run, t)
        in_cassandra = count_rows(cfg, t.name)
        run.count(f"serving.{t.name}", filas_en_cassandra=in_cassandra)
        run.check(f"serving.{t.name}.conteo", in_cassandra == loaded[t.name],
                  f"{loaded[t.name]} filas del mart, {in_cassandra} en Cassandra")
    return loaded


# ------------------------------------------------------------------ consultas

def _fmt(v) -> str:
    if v is None:
        return "null"
    if isinstance(v, float):
        return f"{v:.4f}".rstrip("0").rstrip(".") if v == v else "NaN"
    return str(v)


def format_rows(columns: list[str], rows: list) -> str:
    """Tabla de texto al estilo de cqlsh."""
    cells = [[_fmt(v) for v in r] for r in rows]
    widths = [max([len(c)] + [len(r[i]) for r in cells]) for i, c in enumerate(columns)]
    def line(values, numeric_right=True):
        return " " + " | ".join(
            v.rjust(w) if numeric_right and _is_num(v) else v.ljust(w) for v, w in zip(values, widths))
    out = [line(columns, numeric_right=False), "-" + "-+-".join("-" * w for w in widths) + "-"]
    out += [line(r) for r in cells]
    return "\n".join(x.rstrip() for x in out)


def _is_num(s: str) -> bool:
    return bool(re.fullmatch(r"-?\d+(\.\d+)?", s))


def run_query(session, ks: str, q: queries.Query, values: dict | None = None):
    stmt = session.prepare(queries.statement(q, ks))
    rs = session.execute(stmt, queries.params(q, values))
    return rs.column_names, list(rs)


def run_queries(cfg: dict, out_path: Path, values: dict | None = None) -> str:
    """Corre las consultas con el driver y guarda la salida, como cqlsh: es la evidencia."""
    ks = cfg["serving"]["keyspace"]
    cluster, session = connect(_conn(cfg))
    stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    parts = [f"-- Salida de las consultas de cql/queries.cql contra Cassandra, {stamp}",
             "-- Cada resultado es lo que devuelve Cassandra, sin procesar en el cliente.", ""]
    try:
        for q in queries.QUERIES:
            cols, rows = run_query(session, ks, q, values)
            parts += [f"-- {q.title}", queries.render(q, ks, values) + ";", "", format_rows(cols, rows),
                      "", f"({len(rows)} filas)", "", ""]
    finally:
        cluster.shutdown()
    text = "\n".join(parts)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(text, encoding="utf-8")
    return text


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--consultas", action="store_true", help="correr las consultas y guardar la salida")
    args = ap.parse_args()
    cfg = load_settings()
    if not available(cfg):
        print(f"Cassandra no responde en {cfg['serving']['host']}:{cfg['serving']['port']}. Ver README, sección Cassandra.")
        return 1
    from cpa.spark import get_spark
    spark = get_spark(cfg)
    run = Run("serving", cfg["paths"]["evidence"])
    load_all(spark, cfg, run)
    for name, c in run.counts.items():
        print(name, c)
    spark.stop()
    if args.consultas:
        out = Path(cfg["paths"]["evidence_out"]) / "consultas_cql.txt"
        print(run_queries(cfg, out))
        print("salida guardada en", out)
    print("registro:", run.save())
    failed = [k for k, c in run.checks.items() if not c["ok"]]
    print("controles fallidos:", failed or "ninguno")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
