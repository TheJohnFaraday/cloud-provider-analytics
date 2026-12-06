-- Cloud Provider Analytics - serving model (query-first, ADR-016)
-- Local Cassandra: applied as is. AstraDB: the CREATE KEYSPACE is skipped (keyspaces
-- are created from the Astra console) and the tables are created in that keyspace.

CREATE KEYSPACE IF NOT EXISTS cloud_analytics
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Q1: daily costs and requests per org and service in a date range
--     SELECT ... WHERE org_id = ? AND usage_date >= ? AND usage_date <= ?
CREATE TABLE IF NOT EXISTS cloud_analytics.org_daily_usage_by_service (
  org_id text,
  usage_date date,
  service text,
  org_name text,
  plan_tier text,
  events bigint,
  daily_cost_usd double,
  requests double,
  cpu_hours double,
  storage_gb_hours double,
  genai_tokens bigint,
  carbon_kg double,
  late_recovered_events bigint,
  PRIMARY KEY ((org_id), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC);

-- Q2: top-N services by accumulated cost in the last 14 days for an org
--     SELECT ... WHERE org_id = ? AND as_of_date = ? LIMIT N   (rank is the clustering key)
CREATE TABLE IF NOT EXISTS cloud_analytics.top_services_by_org_14d (
  org_id text,
  as_of_date date,
  rank int,
  service text,
  cost_window_usd double,
  days_with_usage bigint,
  window_days int,
  PRIMARY KEY ((org_id, as_of_date), rank)
) WITH CLUSTERING ORDER BY (rank ASC);

-- Q3 (platform): critical tickets and SLA breach rate per day, last 30 days
--     SELECT ... WHERE severity = 'critical' AND date >= ?
CREATE TABLE IF NOT EXISTS cloud_analytics.tickets_by_severity_date (
  severity text,
  date date,
  tickets bigint,
  open_tickets bigint,
  sla_breached bigint,
  sla_breach_rate double,
  avg_csat double,
  csat_responses bigint,
  avg_resolution_days double,
  PRIMARY KEY ((severity), date)
) WITH CLUSTERING ORDER BY (date DESC);

-- Q3 (per org): same metrics for one org; grain (org_id, date, severity).
--     severity precedes date in the clustering key so the query can fix the
--     severity and range over dates without ALLOW FILTERING.
CREATE TABLE IF NOT EXISTS cloud_analytics.tickets_by_org_date (
  org_id text,
  severity text,
  date date,
  tickets bigint,
  open_tickets bigint,
  sla_breached bigint,
  sla_breach_rate double,
  avg_csat double,
  csat_responses bigint,
  avg_resolution_days double,
  PRIMARY KEY ((org_id), severity, date)
) WITH CLUSTERING ORDER BY (severity ASC, date DESC);

-- Q4: monthly revenue with credits and taxes, normalized to USD
--     SELECT ... WHERE org_id = ?                (per org)
--     SELECT ... WHERE scope = 'all'             (platform)
CREATE TABLE IF NOT EXISTS cloud_analytics.revenue_by_org_month (
  org_id text,
  month text,
  currency text,
  fx_rate_to_usd double,
  fx_source text,
  subtotal_local double,
  subtotal_usd double,
  credits_usd double,
  taxes_usd double,
  revenue_usd double,
  usage_cost_usd double,
  invoices bigint,
  taxes_imputed boolean,
  PRIMARY KEY ((org_id), month)
) WITH CLUSTERING ORDER BY (month DESC);

CREATE TABLE IF NOT EXISTS cloud_analytics.revenue_by_month (
  scope text,
  month text,
  subtotal_usd double,
  credits_usd double,
  taxes_usd double,
  revenue_usd double,
  orgs bigint,
  invoices bigint,
  PRIMARY KEY ((scope), month)
) WITH CLUSTERING ORDER BY (month DESC);

-- Q5: GenAI tokens and estimated cost per day for an org
--     SELECT ... WHERE org_id = ? AND date >= ? AND date <= ?
CREATE TABLE IF NOT EXISTS cloud_analytics.genai_tokens_by_org_date (
  org_id text,
  date date,
  genai_tokens bigint,
  genai_requests double,
  genai_cost_usd double,
  cost_per_1k_tokens_usd double,
  carbon_kg double,
  tokens_measured boolean,
  PRIMARY KEY ((org_id), date)
) WITH CLUSTERING ORDER BY (date DESC);

-- FinOps anomalies: score/flag with cost context per org, and flagged anomalies by month
CREATE TABLE IF NOT EXISTS cloud_analytics.cost_anomaly_mart (
  org_id text,
  usage_date date,
  service text,
  daily_cost_usd double,
  expected_cost_usd double,
  cost_delta_usd double,
  anomaly_score double,
  robust_z double,
  zscore double,
  is_anomaly boolean,
  anomaly_method text,
  PRIMARY KEY ((org_id), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC);

CREATE TABLE IF NOT EXISTS cloud_analytics.cost_anomalies_by_month (
  usage_month text,
  usage_date date,
  org_id text,
  service text,
  daily_cost_usd double,
  expected_cost_usd double,
  anomaly_score double,
  PRIMARY KEY ((usage_month), usage_date, org_id, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, org_id ASC, service ASC);

-- Speed layer (streaming foreachBatch): hourly near-real-time usage per org and service
CREATE TABLE IF NOT EXISTS cloud_analytics.org_service_usage_hourly (
  org_id text,
  usage_date date,
  window_start timestamp,
  service text,
  events bigint,
  cost_usd double,
  requests double,
  updated_at timestamp,
  PRIMARY KEY ((org_id, usage_date), window_start, service)
) WITH CLUSTERING ORDER BY (window_start DESC, service ASC);
