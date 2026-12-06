-- Consultas de serving con los parámetros de la demo. ARCHIVO GENERADO por
-- `python -m cpa.queries` desde src/cpa/queries.py: editar allá, no acá.
--
-- Cada consulta lee una sola partición, sin ALLOW FILTERING, IN ni GROUP BY, y
-- Cassandra devuelve la respuesta en el orden final: el cliente no suma ni ordena (D-14).
-- Organización de la demo: org_53lc58dr. Los datos terminan el 2025-08-31.

-- Consulta 1 (7.4.1): costos y requests diarios de una organización, por servicio, en un rango de fechas
-- Usuario: FinOps. Tabla: org_daily_usage_by_service.
SELECT usage_date, service, daily_cost_usd, requests, cpu_hours, storage_gb_hours, events
FROM cloud_analytics.org_daily_usage_by_service
WHERE org_id = 'org_53lc58dr' AND usage_date >= '2025-08-25' AND usage_date <= '2025-08-31';

-- Consulta 2 (7.4.2): top-N servicios por costo acumulado en los últimos 14 días de una organización
-- Usuario: FinOps. Tabla: org_top_services_14d.
SELECT cost_rank, service, window_cost_usd, share_of_org_cost, days_with_usage, window_start
FROM cloud_analytics.org_top_services_14d
WHERE org_id = 'org_53lc58dr' AND as_of_date = '2025-08-31'
LIMIT 3;

-- Consulta 3 (7.4.3): tickets críticos y tasa de incumplimiento de SLA por día, últimos 30 días
-- Usuario: Soporte. Tabla: support_daily_tickets.
SELECT ticket_date, tickets, sla_breached, sla_breach_rate, open_tickets, csat_avg
FROM cloud_analytics.support_daily_tickets
WHERE severity = 'critical' AND ticket_date >= '2025-08-02' AND ticket_date <= '2025-08-31';

-- Consulta 4 (7.4.4): revenue mensual de una organización en USD, con créditos e impuestos aplicados
-- Usuario: FinOps. Tabla: revenue_by_org_month.
SELECT month, invoices, currencies, subtotal_usd, credits_usd, taxes_usd, revenue_usd, invoices_in_quarantine
FROM cloud_analytics.revenue_by_org_month
WHERE org_id = 'org_53lc58dr';

-- Consulta 5 (7.4.5): tokens de GenAI y costo estimado por día de una organización
-- Usuario: Producto. Tabla: genai_tokens_by_org_date.
SELECT usage_date, genai_tokens, estimated_token_cost_usd, cost_usd, events
FROM cloud_analytics.genai_tokens_by_org_date
WHERE org_id = 'org_53lc58dr' AND usage_date >= '2025-08-18' AND usage_date <= '2025-08-31';

-- Analítica (7.2.6): costos anómalos de un día, del más anómalo al menos
-- Usuario: FinOps. Tabla: cost_anomalies_by_date.
SELECT anomaly_score, org_id, service, daily_cost_usd, baseline_daily_cost_usd, history_days
FROM cloud_analytics.cost_anomalies_by_date
WHERE usage_date = '2025-07-17';
