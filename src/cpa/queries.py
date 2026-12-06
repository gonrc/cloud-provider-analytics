"""Las consultas de serving, en un solo lugar.

El modelo de Cassandra sale de acá (D-14): cada consulta fija por igualdad la clave de
partición de su tabla y recorre el clustering en el orden en que la respuesta tiene que
salir. Ninguna usa ALLOW FILTERING, IN, GROUP BY ni ORDER BY sobre un agregado, y el
cliente no tiene que sumar, ordenar ni filtrar lo que devuelve Cassandra:
tests/test_serving_model.py lo verifica contra cql/schema.cql.

`cql/queries.cql` se genera desde este módulo con los parámetros de la demo, para que
la versión que se corre en cqlsh y la que usa el código no se separen:

    python -m cpa.queries          regenera cql/queries.cql
"""
import re
from dataclasses import dataclass
from datetime import date

from cpa.config import ROOT


@dataclass(frozen=True)
class Query:
    name: str
    title: str      # qué pide la consigna (7.4)
    user: str       # quién la usa
    table: str
    cql: str        # con {ks} para el keyspace y marcadores :nombre para los parámetros


QUERIES = [
    Query(
        "q1", "Consulta 1 (7.4.1): costos y requests diarios de una organización, por servicio, en un rango de fechas",
        "FinOps", "org_daily_usage_by_service",
        "SELECT usage_date, service, daily_cost_usd, requests, cpu_hours, storage_gb_hours, events\n"
        "FROM {ks}.org_daily_usage_by_service\n"
        "WHERE org_id = :org_id AND usage_date >= :desde AND usage_date <= :hasta",
    ),
    Query(
        "q2", "Consulta 2 (7.4.2): top-N servicios por costo acumulado en los últimos 14 días de una organización",
        "FinOps", "org_top_services_14d",
        "SELECT cost_rank, service, window_cost_usd, share_of_org_cost, days_with_usage, window_start\n"
        "FROM {ks}.org_top_services_14d\n"
        "WHERE org_id = :org_id AND as_of_date = :as_of\n"
        "LIMIT :top_n",
    ),
    Query(
        "q3", "Consulta 3 (7.4.3): tickets críticos y tasa de incumplimiento de SLA por día, últimos 30 días",
        "Soporte", "support_daily_tickets",
        "SELECT ticket_date, tickets, sla_breached, sla_breach_rate, open_tickets, csat_avg\n"
        "FROM {ks}.support_daily_tickets\n"
        "WHERE severity = :severity AND ticket_date >= :desde_30d AND ticket_date <= :as_of",
    ),
    Query(
        "q4", "Consulta 4 (7.4.4): revenue mensual de una organización en USD, con créditos e impuestos aplicados",
        "FinOps", "revenue_by_org_month",
        "SELECT month, invoices, currencies, subtotal_usd, credits_usd, taxes_usd, revenue_usd, invoices_in_quarantine\n"
        "FROM {ks}.revenue_by_org_month\n"
        "WHERE org_id = :org_id",
    ),
    Query(
        "q5", "Consulta 5 (7.4.5): tokens de GenAI y costo estimado por día de una organización",
        "Producto", "genai_tokens_by_org_date",
        "SELECT usage_date, genai_tokens, estimated_token_cost_usd, cost_usd, events\n"
        "FROM {ks}.genai_tokens_by_org_date\n"
        "WHERE org_id = :org_id AND usage_date >= :desde_14d AND usage_date <= :as_of",
    ),
    Query(
        "q6", "Analítica (7.2.6): costos anómalos de un día, del más anómalo al menos",
        "FinOps", "cost_anomalies_by_date",
        "SELECT anomaly_score, org_id, service, daily_cost_usd, baseline_daily_cost_usd, history_days\n"
        "FROM {ks}.cost_anomalies_by_date\n"
        "WHERE usage_date = :fecha_anomalias",
    ),
]

BY_NAME = {q.name: q for q in QUERIES}

# Parámetros de la demo. La organización es la de mayor costo total: usa los seis
# servicios, tiene GenAI y sus tres facturas vienen en EUR y USD. Los datos terminan el
# 31/08/2025, así que "hoy" es esa fecha. El día de anomalías es el que más marca.
DEMO = {
    "org_id": "org_53lc58dr",
    "desde": date(2025, 8, 25),
    "hasta": date(2025, 8, 31),
    "as_of": date(2025, 8, 31),
    "top_n": 3,
    "severity": "critical",
    "desde_30d": date(2025, 8, 2),
    "desde_14d": date(2025, 8, 18),
    "fecha_anomalias": date(2025, 7, 17),
}


def statement(q: Query, ks: str) -> str:
    """CQL con marcadores :nombre, listo para session.prepare."""
    return q.cql.format(ks=ks)


def params(q: Query, values: dict | None = None) -> dict:
    """Los parámetros que usa la consulta, tomados de `values` (por defecto, la demo)."""
    values = values or DEMO
    # \b: el parámetro :desde no tiene que coincidir con :desde_30d.
    return {k: v for k, v in values.items() if re.search(rf":{k}\b", q.cql)}


def _literal(v) -> str:
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return str(v)
    return "'" + str(v).replace("'", "''") + "'"


def render(q: Query, ks: str, values: dict | None = None) -> str:
    """CQL con los parámetros escritos como literales, para cqlsh."""
    text = statement(q, ks)
    for k, v in params(q, values).items():
        text = re.sub(rf":{k}\b", _literal(v), text)
    return text


def render_file(ks: str = "cloud_analytics") -> str:
    head = [
        "-- Consultas de serving con los parámetros de la demo. ARCHIVO GENERADO por",
        "-- `python -m cpa.queries` desde src/cpa/queries.py: editar allá, no acá.",
        "--",
        "-- Cada consulta lee una sola partición, sin ALLOW FILTERING, IN ni GROUP BY, y",
        "-- Cassandra devuelve la respuesta en el orden final: el cliente no suma ni ordena (D-14).",
        f"-- Organización de la demo: {DEMO['org_id']}. Los datos terminan el {DEMO['as_of']}.",
        "",
    ]
    body = []
    for q in QUERIES:
        body += [f"-- {q.title}", f"-- Usuario: {q.user}. Tabla: {q.table}.", render(q, ks) + ";", ""]
    return "\n".join(head + body)


def main() -> int:
    out = ROOT / "cql" / "queries.cql"
    out.write_text(render_file(), encoding="utf-8", newline="\n")
    print("escrito", out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
