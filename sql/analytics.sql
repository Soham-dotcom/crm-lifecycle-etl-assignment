-- ============================================================================
-- CRM Lifecycle ETL — Part C Analytics Queries & Verified Results
-- Warehouse: output/warehouse.db (SQLite)
-- Reference as_of_date: 2026-11-16 | Rule Version: 1.0.0
-- Base grain: 1 row per surviving clean lead (240 leads total)
-- ============================================================================


-- ----------------------------------------------------------------------------
-- Question 1: How many leads sit in each lifecycle stage?
-- ----------------------------------------------------------------------------
SELECT
    lifecycle_stage,
    COUNT(DISTINCT lead_id) AS lead_count
FROM lead_routing
WHERE as_of_date = '2026-11-16'
GROUP BY lifecycle_stage
ORDER BY lead_count DESC, lifecycle_stage ASC;

/* Verified Results (Total = 240 surviving leads):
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
SELECT
    CASE WHEN is_suppressed = 1 THEN 'Audit (Suppressed)' ELSE 'Actionable' END AS queue_type,
    assigned_team,
    priority,
    COUNT(DISTINCT lead_id) AS lead_count
FROM lead_routing
WHERE as_of_date = '2026-11-16'
GROUP BY queue_type, assigned_team, priority
ORDER BY
    queue_type ASC,
    assigned_team ASC,
    CASE priority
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
-- (Measured independently of team assignment so Service-held renewals count.)
-- ----------------------------------------------------------------------------
SELECT
    COUNT(DISTINCT lead_id) AS customers_in_renewal_window,
    ROUND(SUM(lifetime_value), 2) AS total_renewal_window_ltv
FROM lead_routing
WHERE as_of_date = '2026-11-16'
  AND in_renewal_window = 1;

-- Breakdown by current owning team:
SELECT
    assigned_team,
    COUNT(DISTINCT lead_id) AS customers_in_renewal_window,
    ROUND(SUM(lifetime_value), 2) AS renewal_window_ltv
FROM lead_routing
WHERE as_of_date = '2026-11-16'
  AND in_renewal_window = 1
GROUP BY assigned_team
ORDER BY renewal_window_ltv DESC, assigned_team ASC;

/* Verified Results:
Total: 12 customers | $423,000.00 observed LTV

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
WITH source_rollup AS (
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
    WHERE r.as_of_date = '2026-11-16'
    GROUP BY d.source
)
SELECT
    RANK() OVER (ORDER BY (1.0 * sql_or_better_leads / total_clean_leads) DESC) AS source_rank,
    source,
    sql_or_better_leads,
    total_clean_leads,
    ROUND(100.0 * sql_or_better_leads / total_clean_leads, 2) AS sql_or_better_pct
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
SELECT
    r.lead_id,
    d.first_name || ' ' || d.last_name AS contact_name,
    d.company,
    r.lifetime_value,
    r.assigned_team,
    r.lifecycle_stage
FROM lead_routing r
JOIN dim_leads d ON d.lead_id = r.lead_id
WHERE r.as_of_date = '2026-11-16'
  AND r.is_customer = 1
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
-- (Demonstrates how fact_lead_lifecycle_snapshots tracks transitions over time
--  without rewriting historical decisions when rules or data change.)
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
