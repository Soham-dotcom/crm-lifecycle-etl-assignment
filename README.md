# CRM Lifecycle ETL Pipeline

A deterministic, idempotent, recoverable nightly ETL pipeline that turns raw CRM extracts into clean relational warehouse tables and actionable team work queues—giving every clean lead one accountable owner, a priority, a recommended next action, a deadline, and a verifiable reason.

Built for the **Furnishka CRM Lifecycle ETL** technical assignment.

---

## Business Results (`as_of_date = 2026-11-16`, `rules v1.0.0`)

- **240 surviving leads** reconciled from `1,471` raw rows (`1,428` accepted, `10` duplicate leads merged with `20` child activities remapped, `33` unusable rows quarantined in [`output/rejects.csv`](output/rejects.csv)).
- **229 actionable leads** routed across 9 operational team queues + **11 disqualified leads** isolated in the [`suppressed.csv`](output/queues/suppressed.csv) audit queue.
- **\$423,000 observed LTV in the 60-day renewal window** (`12` customers): `9` owned by Renewals (\$298,000) and `3` (`L0123`, `L0139`, `L0175`) held by Service for urgent support issues (\$125,000, or **29.55%**).
- **Top SQL-or-better acquisition channel:** **Paid Search** at `23 / 34` (**67.65%**), followed by Trade Show (`66.67%`) and Referral (`61.76%`).
- **7 customers with high-severity unresolved tickets**, led by `L0118` (\$120,000 LTV).

### Concrete Routing Example: `L0139`
Lead **`L0139`** (Apex Foods 36) has an `Escalated` ticket (`T00053`) **and** a \$60,000 contract expiring on `2026-12-15` (29 days out). Because urgent support outranks commercial outreach, **Service** owns the single queue entry (`priority = Critical`, `action_due_date = 2026-11-16`, `recommended_action = "Resolve ticket T00053 before the 2026-12-15 renewal."`). Meanwhile, `in_renewal_window = 1` keeps the \$60,000 counted in renewal reporting so commercial visibility is never lost.

---

## Quickstart (Clean Checkout)

Requires **Python 3.9+** (uses stdlib `sqlite3`, `PyYAML`, and `pytest`).

```powershell
# 1. Install dependencies
python -m pip install -r requirements.txt

# 2. Run the automated test suite (59 tests)
python -m pytest -q

# 3. Run the pipeline twice to verify idempotency
python -m src.pipeline --as-of-date 2026-11-16
python -m src.pipeline --as-of-date 2026-11-16

# 4. Run the one-command end-to-end verifier (isolated dual-run + integrity + SQL checks)
python -m src.verify --as-of-date 2026-11-16
```

To execute the standalone Part C SQL queries against the generated warehouse:

```powershell
sqlite3 output/warehouse.db < sql/analytics.sql
```

---

## Pipeline Architecture

```mermaid
flowchart LR
    Raw["data/raw/*.csv<br/>(5 CRM extracts)"] --> Extract["src/extract.py<br/>Header & zero-lead checks"]
    Extract --> Clean["src/clean.py & src/dedupe.py<br/>Normalize, dedupe, remap FKs, quarantine"]
    Clean --> Score["src/scoring.py<br/>Recency-weighted score + breakdown"]
    Score --> Route["src/routing.py<br/>12-stage precedence + actions & due dates"]
    Route --> Publish["src/load.py<br/>Writer lock + staging + manifest + SQLite tx"]
    Publish --> DB["output/warehouse.db<br/>Current tables + immutable snapshots"]
    Publish --> Queues["output/queues/*.csv<br/>9 team queues + suppressed.csv"]
    Publish --> Rejects["output/rejects.csv<br/>33 quarantined rows with reasons"]
```

---

## Repository Layout

| Path | Description |
|---|---|
| `config/rules.yaml` | Externalized scoring weights, thresholds, proposed SLA offsets, `rule_version`, and `effective_date` |
| `data/raw/` | Unmodified synthetic CRM CSV extracts |
| `docs/lifecycle_design.md` | **Part A:** 12 lifecycle stages, precedence rules, team ownership, and business assumptions |
| `docs/decisions.md` | **Part D:** Data quality reconciliation, publication boundary, recovery, replay semantics, and ops |
| `sql/schema.sql` | SQLite warehouse DDL (dimensions, facts, immutable daily snapshots, rejects, run log) |
| `sql/analytics.sql` | **Part C:** All 5 analytics SQL queries with verified results + Service-held renewal breakdown |
| `src/` | Modular ETL code (`config`, `extract`, `clean`, `dedupe`, `scoring`, `routing`, `load`, `pipeline`, `verify`) |
| `tests/` | 59 `pytest` unit, header-validation, effective-date, replay, failure-injection, and e2e tests |
| `output/` | Generated SQLite warehouse, 10 team queue CSVs (with actions, due dates & score breakdowns), and `rejects.csv` |
