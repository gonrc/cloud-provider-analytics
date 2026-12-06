"""Marts de Gold y Silver de tickets sobre datos chicos armados a mano."""
from datetime import date, datetime, timedelta

import pytest
from pyspark.sql import functions as F

from cpa import gold, silver
from cpa.runlog import Run


def _customers(spark, cfg, orgs=("o1", "o2")):
    spark.createDataFrame([(o, "pro", "retail") for o in orgs], "org_id string, plan_tier string, industry string") \
        .write.parquet(cfg["paths"]["silver"] + "/customers_orgs")


def _daily(spark, cfg, rows):
    """rows: (org_id, usage_date, service, daily_cost_usd, genai_tokens)."""
    full = [(o, d, s, c, t, 10.0, 1) for o, d, s, c, t in rows]
    spark.createDataFrame(full, "org_id string, usage_date date, service string, daily_cost_usd double, "
                                "genai_tokens bigint, requests double, events bigint") \
        .withColumns({"plan_tier": F.lit("pro"), "industry": F.lit("retail")}) \
        .write.parquet(cfg["paths"]["gold"] + "/finops/org_daily_usage_by_service")


D0 = date(2025, 8, 1)


def d(i):
    return D0 + timedelta(days=i)


# ---------------------------------------------------------------- top-N (consulta 2)

def test_top_servicios_suma_la_ventana_y_ordena(spark, cfg):
    cfg["gold"]["top_services_window_days"] = 3
    _customers(spark, cfg)
    _daily(spark, cfg, [
        ("o1", d(0), "compute", 100.0, None),   # sale de la ventana que termina en d(3)
        ("o1", d(1), "compute", 1.0, None),
        ("o1", d(2), "genai", 5.0, 10),
        ("o1", d(3), "storage", 2.0, None),
        ("o1", d(3), "database", 2.0, None),    # empata con storage: decide el nombre
        ("o2", d(3), "compute", 7.0, None),
    ])
    run = Run("test", cfg["paths"]["evidence"])
    gold.build_top_services(spark, cfg, run)
    m = spark.read.parquet(cfg["paths"]["gold"] + "/finops/org_top_services_14d")
    got = [(r.cost_rank, r.service, r.window_cost_usd, r.days_with_usage)
           for r in m.filter("org_id = 'o1' and as_of_date = '2025-08-04'").orderBy("cost_rank").collect()]
    assert got == [(1, "genai", 5.0, 1), (2, "database", 2.0, 1), (3, "storage", 2.0, 1), (4, "compute", 1.0, 1)]
    r = m.filter("org_id = 'o1' and as_of_date = '2025-08-04' and cost_rank = 1").first()
    assert r.window_start == d(1) and r.window_days == 3 and r.window_complete
    assert r.org_window_cost_usd == 10.0 and r.share_of_org_cost == 0.5
    # Las primeras fechas de corte no tienen la ventana completa y lo dicen.
    assert not m.filter("as_of_date = '2025-08-01'").first().window_complete
    # Una fecha sin uso ese día igual tiene ranking si hubo uso dentro de la ventana.
    assert m.filter("org_id = 'o2' and as_of_date = '2025-08-04'").count() == 1
    assert run.checks["gold.org_top_services_14d.reconciliacion"]["ok"]


# ---------------------------------------------------------------- GenAI (consulta 5)

def test_genai_publica_los_dos_costos(spark, cfg):
    cfg["genai"]["price_usd_per_million_tokens"] = 2.0
    _customers(spark, cfg)
    _daily(spark, cfg, [("o1", d(0), "genai", 30.0, 500_000), ("o1", d(1), "genai", 3.0, None),
                        ("o1", d(0), "compute", 9.0, None)])
    silver_events = spark.createDataFrame([(500_000,), (None,)], "genai_tokens bigint")
    silver_events.write.parquet(cfg["paths"]["silver"] + "/usage_events")
    run = Run("test", cfg["paths"]["evidence"])
    out = {r.usage_date: r for r in gold.build_genai(spark, cfg, run).collect()}
    assert set(out) == {d(0), d(1)}
    assert out[d(0)].estimated_token_cost_usd == 1.0 and out[d(0)].cost_usd == 30.0
    # Día solo con eventos v1: sin tokens no hay costo estimado (no es cero).
    assert out[d(1)].genai_tokens is None and out[d(1)].estimated_token_cost_usd is None
    assert run.checks["gold.genai_tokens_by_org_date.reconciliacion"]["ok"]


# ---------------------------------------------------------------- revenue (consulta 4)

def test_revenue_muestra_las_facturas_en_quarantine(spark, cfg):
    _customers(spark, cfg)
    spark.createDataFrame(
        [("i1", "o1", date(2025, 6, 1), "USD", 121.0, 100.0, 0.0, 21.0, False),
         ("i2", "o1", date(2025, 7, 1), "EUR", 110.0, 100.0, 10.0, 20.0, False)],
        "invoice_id string, org_id string, month date, currency string, revenue_usd double, subtotal_usd double, "
        "credits_usd double, taxes_usd double, dq_fx_forced boolean") \
        .write.partitionBy("month").parquet(cfg["paths"]["silver"] + "/billing_monthly")
    spark.createDataFrame([("billing_monthly", '{"invoice_id":"i3","org_id":"o2"}', date(2025, 6, 1))],
                          "source string, record string, month date") \
        .write.partitionBy("month").parquet(cfg["paths"]["quarantine"] + "/billing_monthly_silver")
    run = Run("test", cfg["paths"]["evidence"])
    out = {(r.org_id, r.month): r for r in gold.build_revenue(spark, cfg, run).collect()}
    assert out[("o1", date(2025, 6, 1))].revenue_usd == 121.0
    assert out[("o1", date(2025, 7, 1))].currencies == "EUR"
    q = out[("o2", date(2025, 6, 1))]
    assert q.invoices == 0 and q.invoices_in_quarantine == 1 and q.revenue_usd is None
    assert run.checks["gold.revenue_by_org_month.reconciliacion"]["ok"]


# ---------------------------------------------------------------- tickets (consulta 3)

TICKETS_SCHEMA = ("ticket_id string, org_id string, category string, severity string, created_at date, "
                  "resolved_at date, csat double, sla_breached boolean, ingest_ts timestamp, ingest_date date, "
                  "source_file string, run_id string")


def _bronze_tickets(spark, cfg, rows):
    tech = (datetime(2026, 12, 1), date(2026, 12, 1), "support_tickets.csv", "r0")
    spark.createDataFrame([r + tech for r in rows], TICKETS_SCHEMA) \
        .write.partitionBy("ingest_date").parquet(cfg["paths"]["bronze"] + "/support_tickets")


def test_silver_de_tickets(spark, cfg):
    _customers(spark, cfg)
    _bronze_tickets(spark, cfg, [
        ("t1", "o1", "Billing", " CRITICAL", d(0), d(2), 7.0, True),    # CSAT fuera de rango
        ("t2", "o1", "billing", "low", d(0), None, 4.0, False),          # abierto
        ("t3", "o9", "billing", "low", d(1), d(1), 3.0, False),          # organización inexistente
        ("t4", "o2", "billing", "low", d(3), d(1), 3.0, False),          # resuelto antes de creado
    ])
    run = Run("test", cfg["paths"]["evidence"])
    out = {r.ticket_id: r for r in silver.build_tickets(spark, cfg, run).collect()}
    assert set(out) == {"t1", "t2"}
    assert out["t1"].severity == "critical" and out["t1"].csat is None and out["t1"].csat_raw == 7.0
    assert out["t1"].dq_csat_out_of_range and out["t1"].resolution_days == 2
    assert out["t2"].is_open and out["t2"].resolution_days is None
    q = spark.read.parquet(cfg["paths"]["quarantine"] + "/support_tickets_silver")
    assert sorted(r.dq_rule for r in q.collect()) == ["organizacion_inexistente", "resuelto_antes_de_creado"]
    assert run.checks["silver.support_tickets.conteo"]["ok"]


def test_tickets_por_dia_con_calendario_completo(spark, cfg):
    _customers(spark, cfg)
    _bronze_tickets(spark, cfg, [
        ("t1", "o1", "x", "critical", d(0), d(1), 4.0, True),
        ("t2", "o2", "x", "critical", d(0), None, None, False),
        ("t3", "o1", "x", "low", d(2), d(2), 2.0, False),
    ])
    run = Run("test", cfg["paths"]["evidence"])
    silver.build_tickets(spark, cfg, run)
    daily = gold.build_tickets(spark, cfg, run)
    got = {(r.severity, r.ticket_date): r for r in daily.collect()}
    assert len(got) == 3 * 3  # 3 días × (critical, low, all)
    c0 = got[("critical", d(0))]
    assert (c0.tickets, c0.sla_breached, c0.sla_breach_rate, c0.open_tickets, c0.csat_avg) == (2, 1, 0.5, 1, 4.0)
    # Un día sin tickets críticos tiene fila, con cero tickets y sin tasa.
    c1 = got[("critical", d(1))]
    assert c1.tickets == 0 and c1.sla_breach_rate is None
    assert got[("all", d(0))].tickets == 2 and got[("all", d(2))].tickets == 1
    assert run.checks["gold.tickets.reconciliacion"]["ok"]


# ---------------------------------------------------------------- anomalías

@pytest.mark.parametrize("spike", [False, True])
def test_anomalia_marca_solo_el_pico(spark, cfg, spike):
    cfg["anomaly"].update(z_threshold=3.5, min_days=14)
    _customers(spark, cfg)
    costs = [10.0 + (i % 3) for i in range(20)]
    if spike:
        costs[10] = 400.0
    rows = [("o1", d(i), "compute", c, None) for i, c in enumerate(costs)]
    rows += [("o2", d(i), "compute", 10.0 + i, None) for i in range(5)]  # menos de 14 días: sin score
    _daily(spark, cfg, rows)
    run = Run("test", cfg["paths"]["evidence"])
    out = gold.build_anomalies(spark, cfg, run)
    flagged = [(r.org_id, r.usage_date) for r in out.filter("is_anomaly").collect()]
    assert flagged == ([("o1", d(10))] if spike else [])
    assert out.filter("org_id = 'o2' and anomaly_score is not null").count() == 0
