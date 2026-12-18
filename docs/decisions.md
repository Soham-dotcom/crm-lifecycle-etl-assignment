# Engineering Decisions, Data Quality & Production Operations (Part D)

## 1. Data Quality Findings & Reconciliation (`2026-11-16`)

Every input row is accounted for (`input = accepted + merged + rejected`); nothing is dropped silently.

| Source | Input | Accepted | Merged | Rejected | Key Anomalies Handled |
|---|---:|---:|---:|---:|---|
| `leads.csv` | 259 | 240 | 10 | 9 | 5 missing emails (`L8000`–`L8004`), 4 malformed emails (`L8500`–`L8503`), 10 duplicate emails (`L9000`–`L9009`), mixed dates/countries/status casing, dummy phones (`12345` nulled without dropping lead) |
| `activities.csv` | 963 | 942 | 0 | 21 | 6 duplicate `activity_id`s, 4 future dates (`> 2026-11-16`), 6 orphan `lead_id`s (`L7771`–`L7776`), 5 attached to quarantined leads; 20 activities remapped from duplicate leads to survivors |
| `opportunities.csv` | 99 | 99 | 0 | 0 | 9 currency strings (`$60,000`, etc.) parsed to numeric; future expected `close_date`s retained for open deals |
| `orders.csv` | 68 | 66 | 0 | 2 | 2 orphan `lead_id`s quarantined; 11 currency strings parsed; mixed date formats standardized |
| `tickets.csv` | 82 | 81 | 0 | 1 | 1 orphan `lead_id` quarantined; mixed date formats standardized |
| **Total** | **1,471** | **1,428** | **10** | **33** | All 33 rejects written to `output/rejects.csv` and `etl_rejects`; all 10 merges traced in `lead_id_map` |

---

## 2. Key Architectural Trade-Offs

- **Python + SQLite + PyYAML:** Zero external database server required; runs from a clean checkout in seconds using Python's built-in `sqlite3` with `PRAGMA foreign_keys = ON`. Swapping to DuckDB or Postgres later only touches `src/load.py` and `sql/schema.sql`.
- **Deterministic deduplication:** Grouping by trimmed, lowercased email and keeping the earliest `created_date` (tie-broken by smallest `lead_id`) ensures repeatable survivorship. Only missing/`Unknown` fields are backfilled from duplicates so trusted historical values are never overwritten.
- **Nulling bad phones instead of quarantining:** 148 leads have blank or dummy (`12345`) phones. Since email is the primary B2B CRM identifier, invalid phones are set to `NULL` rather than discarding otherwise valid prospects and customers.
- **Separate `suppressed.csv` audit queue:** Disqualified leads remain in `dim_leads` and `lead_routing` (`is_suppressed = 1`) for complete funnel accounting, while staying isolated from operational outreach queues.
- **Atomic file exports:** Every CSV is written to a `.tmp` file and swapped via `os.replace`, preventing downstream consumers from reading half-written queues.

---

## 3. Nightly Production Operations

### Scheduling & Orchestration
1. **Trigger:** Run nightly (e.g., 02:00 UTC via Airflow, Dagster, or GitHub Actions/cron) **only after** a file-arrival sensor confirms all five extracts and a manifest/checksum file have landed for the target `as_of_date`.
2. **Immutable input archival:** Archive each night's raw extracts alongside the exact `config/rules.yaml` version used (e.g., `s3://crm-etl-archive/dt=2026-11-16/`), enabling exact historical reproduction.
3. **Structured telemetry:** Every run logs `input`, `accepted`, `merged`, `rejected`, `loaded`, and `routed` counts to stdout and inserts an audit record into `etl_runs`.

### Detecting a Bad Run & Recovery
- **Hard fail-fast gates (abort before publishing):**
  - Any of the 5 input files is missing or unreadable.
  - Row reconciliation fails (`input != accepted + merged + rejected`).
  - Foreign-key constraint violation or any surviving lead routed 0 or >1 times.
  - Conflicting replay against an already-published snapshot date (`SnapshotConflictError`).
- **Soft anomaly alerts (page/Slack on-call for review):**
  - Reject rate exceeds rolling 7-day baseline (e.g., `> 5%` of leads or `> 10%` of activities rejected).
  - Sudden stage distribution shift (`> 15%` single-day swing in any stage without a scheduled `rule_version` change).
  - Zero rows in a normally active queue (e.g., `Service` or `Renewals` drops unexpectedly to 0).
- **Recovery:** Because SQLite writes happen inside a single transaction and CSVs swap atomically only after warehouse commit, a failed run leaves the previous night's queues and warehouse intact. Once root cause is fixed, re-running with the same `--as-of-date` is safe and idempotent.

---

## 4. Handling Rule Changes Without Rewriting History

When the business changes a rule—for example, raising the **SQL score threshold from `60` to `70`**—historical routing decisions must remain auditable as they actually occurred on past dates:

1. **Versioned config (`config/rules.yaml`):** Bump `rule_version` (e.g., `1.0.0` → `1.1.0`) and set `effective_date` to the first run date where the new rule applies (`2026-11-17`). Because `sql_score` defines both SQL entry and the MQL upper bound, both move atomically with zero gap or overlap.
2. **Immutable daily snapshots (`fact_lead_lifecycle_snapshots`):** Keyed by `(as_of_date, lead_id)`, every published row records the exact `rule_version`, `lead_score`, `lifecycle_stage`, `assigned_team`, `priority`, and `routing_reason`.
   - Re-running an already-published date with identical inputs and rules is a safe **no-op**.
   - Attempting to re-run `2026-11-16` with `v1.1.0` raises `SnapshotConflictError` **before** any published data is altered.
3. **Pre-deployment impact check:** Running `v1.1.0` (`sql_score: 70`) in isolation against `2026-11-16` shows **exactly 14 leads** moving from `Sales-qualified lead (SQL)` to `Marketing-qualified lead (MQL)` (verified in `tests/test_pipeline_e2e.py`).
4. **Historical replay:** If a past date ever needs to be reproduced, replay it using the archived raw extracts and the archived `rules.yaml` matching that date's `rule_version`.

---

## 5. What We Would Do With More Time

- **Incremental / CDC loading:** Process only newly arrived or updated CRM records via watermarks/hashes rather than full-refreshing current tables.
- **Schema contract validation:** Add Pandera/Pydantic schema checks at extract time to catch renamed or dropped CRM columns before transform.
- **CRM write-back & Slack alerts:** Push critical queues (`Service`, `Renewals` 0–15d) directly to CRM owner fields and team alert channels with retry/dead-letter handling.
- **Fuzzy / domain-based account dedupe:** Link multiple contacts at the same company into an `account_id` hierarchy for account-level LTV and enterprise routing.
