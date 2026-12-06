-- Keyspace y tablas de serving (D-09, D-14). Modelado query-first: cada tabla existe
-- para una consulta de src/cpa/queries.py (cql/queries.cql). La clave de partición es lo
-- que la consulta fija por igualdad y el clustering es el orden en que sale la respuesta.
-- Spark deja todo calculado (sumas, ventanas, rankings, scores): Cassandra solo devuelve.
-- Ninguna consulta usa ALLOW FILTERING, IN ni GROUP BY (tests/test_serving_model.py).
--
-- Local con un solo nodo: SimpleStrategy y factor de replicación 1. En un clúster real
-- iría NetworkTopologyStrategy con factor 3.

CREATE KEYSPACE IF NOT EXISTS cloud_analytics
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Reemplazada por org_top_services_14d (D-17). Para el top-N obligaba a un IN sobre los
-- servicios, un GROUP BY y a ordenar en el cliente.
DROP TABLE IF EXISTS cloud_analytics.org_service_daily_cost;

-- Consulta 1 (FinOps): costos y requests diarios de una organización, por servicio, en un
-- rango de fechas. Partición = organización; el rango de fechas es un tramo contiguo del
-- clustering, de lo más reciente a lo más viejo. Unas 140 filas por organización con 60
-- días; con la retención de Gold (25 meses) serían unas 4.500.
CREATE TABLE IF NOT EXISTS cloud_analytics.org_daily_usage_by_service (
  org_id            text,
  usage_date        date,
  service           text,
  daily_cost_usd    double,
  requests          double,
  cpu_hours         double,
  storage_gb_hours  double,
  genai_tokens      bigint,
  carbon_kg         double,
  events            int,
  late_events       int,
  plan_tier         text,
  industry          text,
  run_id            text,
  loaded_at         timestamp,
  PRIMARY KEY ((org_id), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC);

-- Consulta 2 (FinOps): top-N servicios por costo acumulado en los últimos 14 días. Spark
-- calcula la ventana móvil y el ranking para cada fecha de corte (D-17); el clustering
-- por cost_rank hace que LIMIT N devuelva el top-N ya ordenado. Como el ranking es un
-- valor calculado, la carga reemplaza cada (org_id, as_of_date) entero (D-18).
CREATE TABLE IF NOT EXISTS cloud_analytics.org_top_services_14d (
  org_id             text,
  as_of_date         date,
  cost_rank          int,
  service            text,
  window_cost_usd    double,
  share_of_org_cost  double,
  org_window_cost_usd double,
  days_with_usage    int,
  window_start       date,
  window_days        int,
  window_complete    boolean,
  run_id             text,
  loaded_at          timestamp,
  PRIMARY KEY ((org_id), as_of_date, cost_rank)
) WITH CLUSTERING ORDER BY (as_of_date DESC, cost_rank ASC);

-- Consulta 3 (Soporte): tickets por severidad y día, con una fila por día aunque no haya
-- tickets, y la severidad 'all' con el total del día (D-19). Partición = severidad: crece
-- una fila por día (unas 760 con 25 meses de retención). Es un agregado chico y de pocas
-- lecturas; con más volumen se agregaría el año a la clave de partición.
CREATE TABLE IF NOT EXISTS cloud_analytics.support_daily_tickets (
  severity             text,
  ticket_date          date,
  tickets              int,
  sla_breached         int,
  sla_breach_rate      double,
  open_tickets         int,
  csat_avg             double,
  csat_responses       int,
  avg_resolution_days  double,
  run_id               text,
  loaded_at            timestamp,
  PRIMARY KEY ((severity), ticket_date)
) WITH CLUSTERING ORDER BY (ticket_date DESC);

-- Consulta 4 (FinOps): revenue mensual de una organización en USD, después de créditos e
-- impuestos (D-10). Partición = organización, un mes por fila.
CREATE TABLE IF NOT EXISTS cloud_analytics.revenue_by_org_month (
  org_id                  text,
  month                   date,
  invoices                int,
  invoices_in_quarantine  int,
  currencies              text,
  subtotal_usd            double,
  credits_usd             double,
  taxes_usd               double,
  revenue_usd             double,
  fx_forced_invoices      int,
  plan_tier               text,
  industry                text,
  run_id                  text,
  loaded_at               timestamp,
  PRIMARY KEY ((org_id), month)
) WITH CLUSTERING ORDER BY (month DESC);

-- Consulta 5 (Producto): tokens de GenAI y costo estimado por día de una organización
-- (D-12). Partición = organización, un día por fila.
CREATE TABLE IF NOT EXISTS cloud_analytics.genai_tokens_by_org_date (
  org_id                        text,
  usage_date                    date,
  genai_tokens                  bigint,
  estimated_token_cost_usd      double,
  price_usd_per_million_tokens  double,
  cost_usd                      double,
  requests                      double,
  events                        int,
  run_id                        text,
  loaded_at                     timestamp,
  PRIMARY KEY ((org_id), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC);

-- Analítica (FinOps): los costos marcados como anómalos en un día, del score más alto al
-- más bajo (D-11). Solo se cargan los días marcados. Como el score de un día cambia cuando
-- se recalcula con más historia, la carga reemplaza cada fecha entera (D-18).
CREATE TABLE IF NOT EXISTS cloud_analytics.cost_anomalies_by_date (
  usage_date               date,
  anomaly_score            double,
  org_id                   text,
  service                  text,
  daily_cost_usd           double,
  baseline_daily_cost_usd  double,
  history_days             int,
  z_threshold              double,
  plan_tier                text,
  industry                 text,
  run_id                   text,
  loaded_at                timestamp,
  PRIMARY KEY ((usage_date), anomaly_score, org_id, service)
) WITH CLUSTERING ORDER BY (anomaly_score DESC, org_id ASC, service ASC);
