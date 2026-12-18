-- ============================================================================
-- CRM Lifecycle ETL — Part C Analytics Queries & Verified Results
-- Warehouse: output/warehouse.db (SQLite)
-- Reference as_of_date: 2026-11-16 | Rule Version: 1.0.0
-- Base grain: 1 row per surviving clean lead (240 leads total)
-- Note: Standalone queries default to the active published date in lead_routing
--       via (SELECT MAX(as_of_date) FROM lead_routing). Historical source and
--       ticket reports should be reconstructed from archived extracts because
--       current fact tables are refreshed on each new date.
-- ============================================================================


-- ----------------------------------------------------------------------------
-- Question 1: How many leads sit in each lifecycle stage?
-- ----------------------------------------------------------------------------
WITH active_date AS (
    SELECT MAX(as_of_date) AS as_of_date FROM lead_routing
)
SELECT
    r.lifecycle_stage,
    COUNT(DISTINCT r.lead_id) AS lead_count
FROM lead_routing r
JOIN active_date a ON r.as_of_date = a.as_of_date
GROUP BY r.lifecycle_stage
ORDER BY lead_count DESC, r.lifecycle_stage ASC;

/* Verified Results (2026-11-16, Total = 240 surviving leads):
| lifecycle_stage                | lead_count |
|--------------------------------|-----------:|
| Subscriber                     |         70 |
| Sales-qualified lead (SQL)     |         53 |
| Opportunity                    |         23 |
| Customer – Active              |         16 |
| Customer – Lapsed              |         15 |
| Customer – Onboarding          |         15 |
| Disqualified                   |         11 |
| Dormant                        |         10 |
| Customer – Renewal Window      |          9 |
| Closed Lost                    |          7 |
| Customer – At-Risk / Support   |          7 |
| Marketing-qualified lead (MQL) |          4 |
| TOTAL                          |        240 |
*/


-- ----------------------------------------------------------------------------
-- Question 2: What is the workload (lead count) per team and priority?
-- (Suppressed leads are separated as an audit-only queue.)
-- ----------------------------------------------------------------------------
WITH active_date AS (
    SELECT MAX(as_of_date) AS as_of_date FROM lead_routing
)
SELECT
    CASE WHEN r.is_suppressed = 1 THEN 'Audit (Suppressed)' ELSE 'Actionable' END AS queue_type,
    r.assigned_team,
    r.priority,
    COUNT(DISTINCT r.lead_id) AS lead_count
FROM lead_routing r
JOIN active_date a ON r.as_of_date = a.as_of_date
GROUP BY queue_type, r.assigned_team, r.priority
ORDER BY
    queue_type ASC,
    r.assigned_team ASC,
    CASE r.priority
        WHEN 'Critical' THEN 1
        WHEN 'High'     THEN 2
        WHEN 'Medium'   THEN 3
        ELSE 4
    END;

/* Verified Results (229 actionable leads + 11 suppressed audit leads = 240):
| queue_type         | assigned_team                 | priority | lead_count |
|--------------------|-------------------------------|----------|-----------:|
| Actionable         | Account Management            | Medium   |         16 |
| Actionable         | Customer Success (Onboarding) | High     |         15 |
| Actionable         | Enterprise Sales              | High     |         25 |
| Actionable         | Inside Sales                  | High     |         51 |
| Actionable         | Marketing Nurture             | Medium   |          4 |
| Actionable         | Marketing Nurture             | Low      |         70 |
| Actionable         | Reactivation                  | Low      |         17 |
| Actionable         | Renewals                      | Critical |          5 |
| Actionable         | Renewals                      | High     |          4 |
| Actionable         | Service                       | Critical |          7 |
| Actionable         | Win-back                      | High     |         15 |
| Audit (Suppressed) | Suppressed (Do Not Contact)   | Low      |         11 |
*/


-- ----------------------------------------------------------------------------
-- Question 3: How much customer lifetime value is in the renewal window?
-- (Measured independently of team assignment, plus share held by Service for
--  urgent support issues. Represents observed customer LTV associated with
--  urgent issues, not a forecast of future losses.)
-- ----------------------------------------------------------------------------
WITH active_date AS (
    SELECT MAX(as_of_date) AS as_of_date FROM lead_routing
),
renewal_base AS (
    SELECT
        r.lead_id,
        r.assigned_team,
        r.lifetime_value
    FROM lead_routing r
    JOIN active_date a ON r.as_of_date = a.as_of_date
    WHERE r.in_renewal_window = 1
),
summary AS (
    SELECT
        COUNT(*) AS customers_in_renewal_window,
        COALESCE(SUM(lifetime_value), 0.0) AS total_renewal_window_ltv,
        SUM(CASE WHEN assigned_team = 'Service' THEN 1 ELSE 0 END) AS service_held_customers,
        COALESCE(SUM(CASE WHEN assigned_team = 'Service' THEN lifetime_value ELSE 0.0 END), 0.0) AS service_held_ltv
    FROM renewal_base
)
SELECT
    customers_in_renewal_window,
    ROUND(total_renewal_window_ltv, 2) AS total_renewal_window_ltv,
    service_held_customers,
    ROUND(service_held_ltv, 2) AS service_held_ltv,
    ROUND(100.0 * service_held_ltv / NULLIF(total_renewal_window_ltv, 0.0), 2) AS service_held_ltv_pct
FROM summary;

-- Breakdown by current owning team:
WITH active_date AS (
    SELECT MAX(as_of_date) AS as_of_date FROM lead_routing
)
SELECT
    r.assigned_team,
    COUNT(DISTINCT r.lead_id) AS customers_in_renewal_window,
    ROUND(SUM(r.lifetime_value), 2) AS renewal_window_ltv
FROM lead_routing r
JOIN active_date a ON r.as_of_date = a.as_of_date
WHERE r.in_renewal_window = 1
GROUP BY r.assigned_team
ORDER BY renewal_window_ltv DESC, r.assigned_team ASC;

/* Verified Results (2026-11-16):
Total renewal window: 12 customers | $423,000.00 observed LTV
Service-held share  : 3 customers (L0123, L0139, L0175) | $125,000.00 of $423,000.00 (29.55%)
Note: Observed customer lifetime value associated with urgent support issues.

| assigned_team | customers_in_renewal_window | renewal_window_ltv |
|---------------|----------------------------:|-------------------:|
| Renewals      |                           9 |        $298,000.00 |
| Service       |                           3 |        $125,000.00 |
| TOTAL         |                          12 |        $423,000.00 |
*/


-- ----------------------------------------------------------------------------
-- Question 4: Which lead source produces the best share of SQL-or-better leads?
-- (SQL-or-better = SQL, Opportunity, or any Customer sub-stage.)
-- ----------------------------------------------------------------------------
WITH active_date AS (
    SELECT MAX(as_of_date) AS as_of_date FROM lead_routing
),
source_rollup AS (
    SELECT
        d.source,
        SUM(
            CASE
                WHEN r.is_customer = 1
                  OR r.lifecycle_stage IN ('Opportunity', 'Sales-qualified lead (SQL)')
                THEN 1
                ELSE 0
            END
        ) AS sql_or_better_leads,
        COUNT(DISTINCT d.lead_id) AS total_clean_leads
    FROM dim_leads d
    JOIN lead_routing r ON d.lead_id = r.lead_id
    JOIN active_date a ON r.as_of_date = a.as_of_date
    GROUP BY d.source
)
SELECT
    RANK() OVER (ORDER BY (1.0 * sql_or_better_leads / NULLIF(total_clean_leads, 0)) DESC) AS source_rank,
    source,
    sql_or_better_leads,
    total_clean_leads,
    ROUND(100.0 * sql_or_better_leads / NULLIF(total_clean_leads, 0), 2) AS sql_or_better_pct
FROM source_rollup
ORDER BY source_rank ASC, source ASC;

/* Verified Results (Paid Search leads at 67.65%):
| source_rank | source      | sql_or_better_leads | total_clean_leads | sql_or_better_pct |
|------------:|-------------|--------------------:|------------------:|------------------:|
|           1 | Paid Search |                  23 |                34 |            67.65% |
|           2 | Trade Show  |                  20 |                30 |            66.67% |
|           3 | Referral    |                  21 |                34 |            61.76% |
|           4 | Website     |                  23 |                40 |            57.50% |
|           5 | Webinar     |                  19 |                34 |            55.88% |
|           6 | Partner     |                  17 |                36 |            47.22% |
|           7 | Outbound    |                  15 |                32 |            46.88% |
*/


-- ----------------------------------------------------------------------------
-- Question 5: Which customers have a high-severity open ticket, ranked by value?
-- (Unresolved = Open, Pending, Escalated; EXISTS avoids multiplying customer LTV.)
-- ----------------------------------------------------------------------------
WITH active_date AS (
    SELECT MAX(as_of_date) AS as_of_date FROM lead_routing
)
SELECT
    r.lead_id,
    d.first_name || ' ' || d.last_name AS contact_name,
    d.company,
    r.lifetime_value,
    r.assigned_team,
    r.lifecycle_stage
FROM lead_routing r
JOIN active_date a ON r.as_of_date = a.as_of_date
JOIN dim_leads d ON d.lead_id = r.lead_id
WHERE r.is_customer = 1
  AND EXISTS (
      SELECT 1
      FROM fact_tickets t
      WHERE t.lead_id = r.lead_id
        AND t.status IN ('Open', 'Pending', 'Escalated')
        AND t.severity = 'High'
  )
ORDER BY r.lifetime_value DESC, r.lead_id ASC;

/* Verified Results (7 customers, led by L0118 at $120,000):
| lead_id | contact_name | company              | lifetime_value | assigned_team | lifecycle_stage              |
|---------|--------------|----------------------|---------------:|---------------|------------------------------|
| L0118   | Isha Kapoor  | Pioneer Finance 91   |    $120,000.00 | Service       | Customer – At-Risk / Support |
| L0139   | Emma Singh   | Apex Foods 36        |     $60,000.00 | Service       | Customer – At-Risk / Support |
| L0175   | Nina Mehta   | Summit Labs 79       |     $60,000.00 | Service       | Customer – At-Risk / Support |
| L0228   | Hana Khan    | Apex Health 48       |     $24,000.00 | Service       | Customer – At-Risk / Support |
| L0133   | Rohan Brown  | Cedar Studio 72      |     $12,000.00 | Service       | Customer – At-Risk / Support |
| L0037   | Kabir Roy    | Pioneer Logistics 58 |      $5,000.00 | Service       | Customer – At-Risk / Support |
| L0123   | Dev Patel    | North Finance 65     |      $5,000.00 | Service       | Customer – At-Risk / Support |
*/


-- ----------------------------------------------------------------------------
-- Stretch Query 6: Stage movement between two published snapshot dates
-- (Uses dated snapshots in fact_lead_lifecycle_snapshots to track transitions
--  without rewriting historical decisions.)
-- ----------------------------------------------------------------------------
SELECT
    prev.lead_id,
    prev.as_of_date AS prev_date,
    prev.rule_version AS prev_rule_version,
    prev.lifecycle_stage AS prev_stage,
    curr.as_of_date AS curr_date,
    curr.rule_version AS curr_rule_version,
    curr.lifecycle_stage AS curr_stage
FROM fact_lead_lifecycle_snapshots prev
JOIN fact_lead_lifecycle_snapshots curr
  ON prev.lead_id = curr.lead_id
WHERE prev.as_of_date = '2026-11-16'
  AND curr.as_of_date = '2026-11-17'
  AND prev.lifecycle_stage <> curr.lifecycle_stage
ORDER BY prev.lead_id ASC;
