"""Gold: un mart por pregunta de negocio (consigna 7.3), con el grano de su consulta.

FinOps
- org_daily_usage_by_service: organización × día × servicio, con costo, requests,
  horas de CPU, GB-hora, tokens de GenAI, carbono, eventos y eventos tardíos. Es la
  agregación de la sección 9 del diseño (map, shuffle, reduce) con el join replicado a
  customers_orgs. La capa speed lo recalcula por fechas.
- cost_anomaly_mart (D-11): z robusto (MAD) sobre log(1 + costo diario) contra la
  historia de la misma organización y servicio.
- org_top_services_14d (D-17): para cada organización y fecha de corte, el costo de
  cada servicio en los 14 días que terminan esa fecha y su puesto en el ranking. La
  consulta 2 lee el top-N ya ordenado.
- revenue_by_org_month (D-10): revenue en USD por organización y mes, con las facturas
  que quedaron en quarantine a la vista.
Soporte
- tickets_by_org_date: tickets por organización, día de creación y severidad.
- tickets_daily_by_severity (D-19): lo mismo por severidad y día, con todos los días
  del calendario y la severidad 'all' con el total del día.
Producto
- genai_tokens_by_org_date (D-12): tokens, costo registrado y costo estimado por tokens.

Los marts que se recalculan enteros se escriben con sobrescritura estática, que
reemplaza la tabla completa. org_daily_usage_by_service usa la dinámica, porque la
capa speed recalcula solo las fechas de cada micro-lote. Cada mart tiene un control de
reconciliación contra Silver o contra el mart del que sale.

Uso: python -m cpa.gold
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException
from pyspark.sql.window import Window

from cpa.config import load_settings
from cpa.runlog import Run
from cpa.spark import get_spark


def _metric(name: str):
    return F.sum(F.when(F.col("metric") == name, F.col("value"))).alias(name)


def _ratio(num: str, den: str, digits: int):
    # Spark 4 trae ANSI activado: dividir por cero corta el job, así que se protege.
    return F.when(F.col(den) > 0, F.round(F.col(num) / F.col(den), digits))


def _stamp(df: DataFrame, run: Run) -> DataFrame:
    return df.withColumn("run_id", F.lit(run.run_id)).withColumn("computed_at", F.current_timestamp())


def _write_full(df: DataFrame, path: str, partition: str | None) -> None:
    """Reemplaza el mart entero: no quedan particiones de una corrida anterior."""
    w = (df.repartition(partition) if partition else df.coalesce(1)).write.mode("overwrite")
    w = w.option("partitionOverwriteMode", "static")
    (w.partitionBy(partition) if partition else w).parquet(path)


def _customers(spark: SparkSession, cfg: dict) -> DataFrame:
    return spark.read.parquet(f"{cfg['paths']['silver']}/customers_orgs").select("org_id", "plan_tier", "industry")


def _daily(spark: SparkSession, cfg: dict) -> DataFrame:
    return spark.read.parquet(f"{cfg['paths']['gold']}/finops/org_daily_usage_by_service")


def _calendar(spark: SparkSession, lo, hi, name: str) -> DataFrame:
    return spark.range((hi - lo).days + 1).select(F.date_add(F.lit(lo), F.col("id").cast("int")).alias(name))


# ---------------------------------------------------------------- FinOps

def build_daily(spark: SparkSession, cfg: dict, run: Run, dates: list | None = None) -> DataFrame:
    paths = cfg["paths"]
    s = spark.read.parquet(f"{paths['silver']}/usage_events")
    if dates is not None:
        s = s.filter(F.col("event_date").isin(dates))
    daily = _stamp(
        s.groupBy("org_id", F.col("event_date").alias("usage_date"), "service")
        .agg(
            F.round(F.sum("cost_usd_increment"), 4).alias("daily_cost_usd"),
            _metric("requests"), _metric("cpu_hours"), _metric("storage_gb_hours"),
            F.sum("genai_tokens").alias("genai_tokens"),
            F.round(F.sum("carbon_kg"), 6).alias("carbon_kg"),
            F.count("*").alias("events"),
            F.sum(F.col("is_late").cast("int")).alias("late_events"),
        )
        .join(F.broadcast(_customers(spark, cfg)), "org_id", "left"), run
    ).cache()
    (daily.repartition("usage_date").write.mode("overwrite").partitionBy("usage_date")
          .parquet(f"{paths['gold']}/finops/org_daily_usage_by_service"))

    cost_silver = s.agg(F.sum("cost_usd_increment")).first()[0] or 0.0
    cost_gold = daily.agg(F.sum("daily_cost_usd")).first()[0] or 0.0
    rows = daily.count()
    run.count("gold.org_daily_usage_by_service", filas=rows, costo_silver=round(cost_silver, 2), costo_gold=round(cost_gold, 2),
              fechas=len(dates) if dates is not None else daily.select("usage_date").distinct().count())
    run.check("gold.org_daily_usage_by_service.reconciliacion", abs(cost_silver - cost_gold) < 0.01,
              f"Silver {cost_silver:,.2f} USD vs Gold {cost_gold:,.2f} USD")
    daily.unpersist()
    return daily


def build_anomalies(spark: SparkSession, cfg: dict, run: Run) -> DataFrame:
    paths, a = cfg["paths"], cfg["anomaly"]
    d = _daily(spark, cfg).select("org_id", "usage_date", "service", "daily_cost_usd", "events", "plan_tier", "industry")
    d = d.withColumn("log_cost", F.log1p(F.greatest(F.col("daily_cost_usd"), F.lit(0.0))))
    key = Window.partitionBy("org_id", "service")
    d = d.withColumn("history_days", F.count("*").over(key))
    med = d.groupBy("org_id", "service").agg(F.percentile_approx("log_cost", 0.5, 10000).alias("median_log_cost"))
    d = d.join(med, ["org_id", "service"]).withColumn("abs_dev", F.abs(F.col("log_cost") - F.col("median_log_cost")))
    mad = d.groupBy("org_id", "service").agg(F.percentile_approx("abs_dev", 0.5, 10000).alias("mad_log_cost"))
    out = _stamp(
        d.join(mad, ["org_id", "service"])
        .withColumn("anomaly_score", F.when((F.col("history_days") >= a["min_days"]) & (F.col("mad_log_cost") > 0),
                                            F.round(0.6745 * (F.col("log_cost") - F.col("median_log_cost")) / F.col("mad_log_cost"), 3)))
        .withColumn("is_anomaly", F.coalesce(F.col("anomaly_score") > a["z_threshold"], F.lit(False)))
        .withColumn("baseline_daily_cost_usd", F.round(F.expm1("median_log_cost"), 4))
        .withColumn("z_threshold", F.lit(float(a["z_threshold"])))
        .drop("log_cost", "abs_dev"), run
    ).cache()
    _write_full(out, f"{paths['gold']}/finops/cost_anomaly_mart", "usage_date")
    run.count("gold.cost_anomaly_mart", filas=out.count(), con_score=out.filter("anomaly_score is not null").count(),
              anomalias=out.filter("is_anomaly").count(), umbral=a["z_threshold"])
    out.unpersist()
    return out


def build_top_services(spark: SparkSession, cfg: dict, run: Run) -> DataFrame:
    """Consulta 2: costo por servicio en la ventana móvil que termina en cada fecha, y su ranking.

    Para cada fecha de corte del calendario se suman los días de la ventana
    (as_of_date - n, as_of_date]. Es un join contra el calendario, que es chico y va por
    broadcast: cada fila diaria aparece en las n ventanas que la contienen. Después, un
    row_number por (org_id, as_of_date) ordenado por costo da el puesto; el empate se
    resuelve por nombre de servicio para que el ranking sea determinístico.
    """
    paths = cfg["paths"]
    n = int(cfg["gold"]["top_services_window_days"])
    d = _daily(spark, cfg).select("org_id", "usage_date", "service", "daily_cost_usd")
    lo, hi = d.agg(F.min("usage_date"), F.max("usage_date")).first()
    cal = _calendar(spark, lo, hi, "as_of_date")
    in_window = (F.col("usage_date") <= F.col("as_of_date")) & (F.col("usage_date") > F.date_sub(F.col("as_of_date"), n))
    agg = (d.join(F.broadcast(cal), in_window)
           .groupBy("org_id", "as_of_date", "service")
           .agg(F.round(F.sum("daily_cost_usd"), 4).alias("window_cost_usd"), F.count("*").alias("days_with_usage")))
    rank = Window.partitionBy("org_id", "as_of_date").orderBy(F.desc("window_cost_usd"), F.asc("service"))
    org = Window.partitionBy("org_id", "as_of_date")
    out = _stamp(
        agg.withColumn("cost_rank", F.row_number().over(rank))
        .withColumn("org_window_cost_usd", F.round(F.sum("window_cost_usd").over(org), 4))
        .withColumn("share_of_org_cost", _ratio("window_cost_usd", "org_window_cost_usd", 4))
        .withColumn("window_start", F.date_sub(F.col("as_of_date"), n - 1))
        .withColumn("window_days", F.lit(n))
        .withColumn("window_complete", F.col("window_start") >= F.lit(lo)), run
    ).cache()
    _write_full(out, f"{paths['gold']}/finops/org_top_services_14d", "as_of_date")

    # Control: en la última fecha, la suma del mart es el costo de Gold de los últimos n días.
    last = out.filter(F.col("as_of_date") == F.lit(hi)).agg(F.sum("window_cost_usd")).first()[0] or 0.0
    expected = d.filter(F.col("usage_date") > F.date_sub(F.lit(hi), n)).agg(F.sum("daily_cost_usd")).first()[0] or 0.0
    rows = out.count()
    unique = out.select("org_id", "as_of_date", "cost_rank").distinct().count()
    run.count("gold.org_top_services_14d", filas=rows, fechas_de_corte=cal.count(), ventana_dias=n,
              costo_ultima_ventana=round(last, 2))
    run.check("gold.org_top_services_14d.reconciliacion", abs(last - expected) < 0.05 and unique == rows,
              f"ventana al {hi}: mart {last:,.2f} USD vs Gold {expected:,.2f} USD; puestos únicos {unique} de {rows}")
    out.unpersist()
    return out


def _read_or_none(spark: SparkSession, path: str) -> DataFrame | None:
    try:
        return spark.read.parquet(path)
    except AnalysisException:
        return None


def build_revenue(spark: SparkSession, cfg: dict, run: Run) -> DataFrame:
    """Consulta 4: revenue en USD por organización y mes, desde Silver de facturación (D-10).

    Las facturas que quedaron en quarantine (subtotal negativo) no suman revenue, pero
    se cuentan en invoices_in_quarantine: FinOps ve que a ese mes le falta una factura en
    lugar de ver un revenue bajo sin explicación.
    """
    paths = cfg["paths"]
    b = spark.read.parquet(f"{paths['silver']}/billing_monthly")
    valid = b.groupBy("org_id", "month").agg(
        F.count("*").alias("invoices"),
        F.concat_ws(",", F.array_sort(F.collect_set("currency"))).alias("currencies"),
        F.round(F.sum("subtotal_usd"), 4).alias("subtotal_usd"),
        F.round(F.sum("credits_usd"), 4).alias("credits_usd"),
        F.round(F.sum("taxes_usd"), 4).alias("taxes_usd"),
        F.round(F.sum("revenue_usd"), 4).alias("revenue_usd"),
        F.sum(F.col("dq_fx_forced").cast("int")).alias("fx_forced_invoices"),
    )
    q = _read_or_none(spark, f"{paths['quarantine']}/billing_monthly_silver")
    if q is None:
        q = spark.createDataFrame([], "org_id string, month date, invoices_in_quarantine bigint")
    else:
        q = (q.select(F.get_json_object("record", "$.org_id").alias("org_id"), F.col("month").cast("date").alias("month"))
             .groupBy("org_id", "month").agg(F.count("*").alias("invoices_in_quarantine")))
    out = _stamp(
        valid.join(q, ["org_id", "month"], "full")
        .fillna(0, subset=["invoices", "invoices_in_quarantine", "fx_forced_invoices"])
        .join(F.broadcast(_customers(spark, cfg)), "org_id", "left"), run
    ).cache()
    _write_full(out, f"{paths['gold']}/finops/revenue_by_org_month", "month")

    rev_silver = b.agg(F.sum("revenue_usd")).first()[0] or 0.0
    rev_gold = out.agg(F.sum("revenue_usd")).first()[0] or 0.0
    invoices = out.agg(F.sum("invoices")).first()[0] or 0
    run.count("gold.revenue_by_org_month", filas=out.count(), revenue_usd=round(rev_gold, 2), facturas=invoices,
              facturas_en_quarantine=out.agg(F.sum("invoices_in_quarantine")).first()[0] or 0)
    run.check("gold.revenue_by_org_month.reconciliacion", abs(rev_silver - rev_gold) < 0.05 and invoices == b.count(),
              f"Silver {rev_silver:,.2f} USD vs Gold {rev_gold:,.2f} USD; {invoices} facturas")
    out.unpersist()
    return out


# ---------------------------------------------------------------- Soporte

TICKET_SUMS = ["tickets", "sla_breached", "open_tickets", "csat_sum", "csat_responses",
               "resolution_days_sum", "resolved_tickets"]


def _ticket_sums():
    return [F.sum(c).alias(c) for c in TICKET_SUMS]


def _ticket_rates(df: DataFrame) -> DataFrame:
    return (df.withColumn("sla_breach_rate", _ratio("sla_breached", "tickets", 4))
            .withColumn("csat_avg", _ratio("csat_sum", "csat_responses", 3))
            .withColumn("avg_resolution_days", _ratio("resolution_days_sum", "resolved_tickets", 2)))


def build_tickets(spark: SparkSession, cfg: dict, run: Run) -> DataFrame:
    """Consulta 3: tickets, incumplimiento de SLA, abiertos y CSAT por día.

    tickets_by_org_date guarda sumas y no promedios, para que cualquier agregado de
    más arriba (por severidad, por día) se calcule bien. tickets_daily_by_severity tiene
    todos los días del calendario, también los que no tuvieron tickets, para que la
    evolución diaria no saltee días, y la severidad 'all' con el total del día (D-19).
    open_tickets son los tickets creados ese día que siguen sin resolved_at.
    """
    paths = cfg["paths"]
    t = spark.read.parquet(f"{paths['silver']}/support_tickets")
    by_org = _stamp(_ticket_rates(
        t.groupBy("org_id", F.col("created_at").alias("ticket_date"), "severity").agg(
            F.count("*").alias("tickets"),
            F.sum(F.col("sla_breached").cast("int")).alias("sla_breached"),
            F.sum(F.col("is_open").cast("int")).alias("open_tickets"),
            F.sum("csat").alias("csat_sum"),
            F.count("csat").alias("csat_responses"),
            F.sum("resolution_days").alias("resolution_days_sum"),
            F.count("resolution_days").alias("resolved_tickets"),
        )), run
    ).cache()
    _write_full(by_org, f"{paths['gold']}/support/tickets_by_org_date", "ticket_date")

    lo, hi = t.agg(F.min("created_at"), F.max("created_at")).first()
    severities = sorted(r[0] for r in t.select("severity").distinct().collect() if r[0]) + ["all"]
    grid = _calendar(spark, lo, hi, "ticket_date").crossJoin(
        spark.createDataFrame([(s,) for s in severities], "severity string"))
    per_sev = by_org.groupBy("ticket_date", "severity").agg(*_ticket_sums())
    total = by_org.groupBy("ticket_date").agg(*_ticket_sums()).withColumn("severity", F.lit("all"))
    daily = _stamp(_ticket_rates(
        grid.join(per_sev.unionByName(total), ["ticket_date", "severity"], "left")
        .fillna(0, subset=["tickets", "sla_breached", "open_tickets", "csat_responses", "resolved_tickets"])
    ), run).cache()
    _write_full(daily, f"{paths['gold']}/support/tickets_daily_by_severity", "severity")

    n_silver = t.count()
    n_sev = daily.filter(F.col("severity") != "all").agg(F.sum("tickets")).first()[0] or 0
    n_all = daily.filter(F.col("severity") == "all").agg(F.sum("tickets")).first()[0] or 0
    run.count("gold.tickets_by_org_date", filas=by_org.count(), tickets=n_silver)
    run.count("gold.tickets_daily_by_severity", filas=daily.count(), dias=(hi - lo).days + 1, severidades=severities,
              criticos=daily.filter(F.col("severity") == "critical").agg(F.sum("tickets")).first()[0] or 0)
    run.check("gold.tickets.reconciliacion", n_silver == n_sev == n_all,
              f"Silver {n_silver} tickets; por severidad {n_sev}; total diario {n_all}")
    by_org.unpersist()
    daily.unpersist()
    return daily


# ---------------------------------------------------------------- Producto

def build_genai(spark: SparkSession, cfg: dict, run: Run) -> DataFrame:
    """Consulta 5: tokens de GenAI por organización y día, con los dos costos de D-12.

    Sale del mart diario filtrado a genai, así que cierra con la consulta 1 por
    construcción. Los días con solo eventos v1 no tienen tokens: quedan nulos, igual
    que el costo estimado ("no se midió" no es "fue cero").
    """
    paths = cfg["paths"]
    price = float(cfg["genai"]["price_usd_per_million_tokens"])
    out = _stamp(
        _daily(spark, cfg).filter(F.col("service") == "genai")
        .select("org_id", "usage_date", "genai_tokens", F.col("daily_cost_usd").alias("cost_usd"), "requests", "events",
                "plan_tier", "industry")
        .withColumn("estimated_token_cost_usd", F.round(F.col("genai_tokens") * F.lit(price) / F.lit(1e6), 6))
        .withColumn("price_usd_per_million_tokens", F.lit(price)), run
    ).cache()
    _write_full(out, f"{paths['gold']}/product/genai_tokens_by_org_date", "usage_date")

    tokens_silver = spark.read.parquet(f"{paths['silver']}/usage_events").agg(F.sum("genai_tokens")).first()[0] or 0
    tokens_gold = out.agg(F.sum("genai_tokens")).first()[0] or 0
    run.count("gold.genai_tokens_by_org_date", filas=out.count(), tokens=tokens_gold,
              costo_estimado_usd=round(out.agg(F.sum("estimated_token_cost_usd")).first()[0] or 0.0, 2),
              costo_registrado_usd=round(out.agg(F.sum("cost_usd")).first()[0] or 0.0, 2))
    run.check("gold.genai_tokens_by_org_date.reconciliacion", tokens_silver == tokens_gold,
              f"Silver {tokens_silver:,} tokens vs Gold {tokens_gold:,}")
    out.unpersist()
    return out


def build_marts(spark: SparkSession, cfg: dict, run: Run) -> None:
    """Todos los marts que salen del mart diario o de los maestros. Corre en la capa batch."""
    build_anomalies(spark, cfg, run)
    build_top_services(spark, cfg, run)
    build_revenue(spark, cfg, run)
    build_tickets(spark, cfg, run)
    build_genai(spark, cfg, run)


def main() -> int:
    cfg = load_settings()
    spark = get_spark(cfg)
    run = Run("gold", cfg["paths"]["evidence"])
    build_daily(spark, cfg, run)
    build_marts(spark, cfg, run)
    for table, c in run.counts.items():
        print(table, c)
    for name, c in run.checks.items():
        print(name, "OK" if c["ok"] else "FALLA", c["detail"])
    print("registro:", run.save())
    spark.stop()
    return 0 if all(c["ok"] for c in run.checks.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
