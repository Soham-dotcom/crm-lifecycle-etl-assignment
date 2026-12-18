PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS dim_leads (
    lead_id TEXT PRIMARY KEY,
    first_name TEXT NOT NULL,
    last_name TEXT NOT NULL,
    email TEXT NOT NULL UNIQUE,
    phone TEXT,
    company TEXT,
    company_size INTEGER,
    industry TEXT,
    country TEXT NOT NULL,
    source TEXT NOT NULL,
    lead_status TEXT NOT NULL,
    created_date TEXT NOT NULL,
    owner TEXT
);

CREATE TABLE IF NOT EXISTS lead_id_map (
    original_lead_id TEXT PRIMARY KEY,
    surviving_lead_id TEXT NOT NULL REFERENCES dim_leads(lead_id),
    merge_reason TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_activities (
    activity_id TEXT PRIMARY KEY,
    lead_id TEXT NOT NULL REFERENCES dim_leads(lead_id),
    activity_type TEXT NOT NULL,
    activity_date TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_opportunities (
    opp_id TEXT PRIMARY KEY,
    lead_id TEXT NOT NULL REFERENCES dim_leads(lead_id),
    stage TEXT NOT NULL,
    amount REAL NOT NULL,
    close_date TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_orders (
    order_id TEXT PRIMARY KEY,
    lead_id TEXT NOT NULL REFERENCES dim_leads(lead_id),
    order_date TEXT NOT NULL,
    amount REAL NOT NULL,
    contract_end_date TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_tickets (
    ticket_id TEXT PRIMARY KEY,
    lead_id TEXT NOT NULL REFERENCES dim_leads(lead_id),
    opened_date TEXT NOT NULL,
    status TEXT NOT NULL,
    severity TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lead_routing (
    lead_id TEXT PRIMARY KEY REFERENCES dim_leads(lead_id),
    as_of_date TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    is_customer INTEGER NOT NULL CHECK (is_customer IN (0, 1)),
    lifetime_value REAL NOT NULL DEFAULT 0.0,
    latest_order_date TEXT,
    latest_contract_end_date TEXT,
    days_to_expiry INTEGER,
    in_renewal_window INTEGER NOT NULL CHECK (in_renewal_window IN (0, 1)),
    lead_score REAL NOT NULL DEFAULT 0.0,
    lifecycle_stage TEXT NOT NULL,
    assigned_team TEXT NOT NULL,
    priority TEXT NOT NULL,
    routing_reason TEXT NOT NULL,
    is_suppressed INTEGER NOT NULL CHECK (is_suppressed IN (0, 1))
);

CREATE TABLE IF NOT EXISTS fact_lead_lifecycle_snapshots (
    as_of_date TEXT NOT NULL,
    lead_id TEXT NOT NULL REFERENCES dim_leads(lead_id),
    rule_version TEXT NOT NULL,
    is_customer INTEGER NOT NULL CHECK (is_customer IN (0, 1)),
    lifetime_value REAL NOT NULL DEFAULT 0.0,
    days_to_expiry INTEGER,
    in_renewal_window INTEGER NOT NULL CHECK (in_renewal_window IN (0, 1)),
    lead_score REAL NOT NULL DEFAULT 0.0,
    lifecycle_stage TEXT NOT NULL,
    assigned_team TEXT NOT NULL,
    priority TEXT NOT NULL,
    routing_reason TEXT NOT NULL,
    is_suppressed INTEGER NOT NULL CHECK (is_suppressed IN (0, 1)),
    PRIMARY KEY (as_of_date, lead_id)
);

CREATE TABLE IF NOT EXISTS etl_rejects (
    reject_id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_table TEXT NOT NULL,
    record_id TEXT NOT NULL,
    original_lead_id TEXT,
    reject_reason TEXT NOT NULL,
    raw_payload TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS etl_runs (
    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
    as_of_date TEXT NOT NULL,
    rule_version TEXT NOT NULL,
    status TEXT NOT NULL,
    counts_json TEXT NOT NULL,
    executed_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_activities_lead_id ON fact_activities(lead_id);
CREATE INDEX IF NOT EXISTS idx_opportunities_lead_id ON fact_opportunities(lead_id);
CREATE INDEX IF NOT EXISTS idx_orders_lead_id ON fact_orders(lead_id);
CREATE INDEX IF NOT EXISTS idx_tickets_lead_id ON fact_tickets(lead_id);
CREATE INDEX IF NOT EXISTS idx_routing_stage ON lead_routing(lifecycle_stage);
CREATE INDEX IF NOT EXISTS idx_routing_team_priority ON lead_routing(assigned_team, priority);
