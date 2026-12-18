# CRM Lifecycle ETL Pipeline

A deterministic, idempotent, crash-recoverable nightly ETL pipeline that turns raw CRM extracts into clean relational warehouse tables and actionable team work queues—giving every clean lead one accountable owner, a priority, a recommended next action, a deadline, and a verifiable reason.

Built for the **Furnishka CRM Lifecycle ETL** technical assignment.

## Contents
- [Business Results (`2026-11-16`)](#business-results-as_of_date--2026-11-16-rules-v100)
- [Reviewer Quickstart (Windows PowerShell)](#reviewer-quickstart-windows-powershell)
- [Runtime-Only Installation](#runtime-only-installation)
- [Pipeline Architecture](#pipeline-architecture)
- [Data & Output Reference](#data--output-reference)
- [Repository Layout](#repository-layout)

---

## Business Results (`as_of_date = 2026-11-16`, `rules v1.0.0`)

- **240 surviving leads** reconciled from `1,471` raw rows (`1,428` accepted, `10` duplicate leads merged with `20` child activities remapped, `33` unusable rows quarantined in [`output/rejects.csv`](output/rejects.csv)).
- **229 actionable leads** routed across 9 operational team queues + **11 disqualified leads** isolated in [`output/queues/suppressed.csv`](output/queues/suppressed.csv) (audit only).
- **\$423,000 observed LTV in the 60-day renewal window** (`12` customers): `9` owned by Renewals (\$298,000) and `3` (`L0123`, `L0139`, `L0175`) held by Service for urgent support issues (\$125,000, or **29.55%**).
- **Top SQL-or-better acquisition channel:** **Paid Search** at `23 / 34` (**67.65%**), followed by Trade Show (`66.67%`) and Referral (`61.76%`).
- **7 customers with high-severity unresolved tickets**, led by `L0118` (\$120,000 LTV).

### Concrete Routing Example: `L0139`
Lead **`L0139`** (Apex Foods 36) has an `Escalated` ticket (`T00053`) **and** a \$60,000 contract expiring on `2026-12-15` (29 days out). Because urgent support outranks commercial outreach, **Service** owns the single queue entry (`priority = Critical`, `action_due_date = 2026-11-16`, `recommended_action = "Resolve ticket T00053 before the 2026-12-15 renewal."`). Meanwhile, `in_renewal_window = 1` keeps the \$60,000 counted in renewal reporting so commercial visibility is never lost.

---

## Reviewer Quickstart (Windows PowerShell)

- **Supported Python:** Python 3.9+ (verified locally on Python 3.13.9; GitHub Actions CI tests Python 3.9 and 3.13 on Linux and Windows).
- **Dependencies:** [`requirements.txt`](requirements.txt) is runtime-only (`PyYAML`); [`requirements-dev.txt`](requirements-dev.txt) adds `pytest`, `pytest-cov`, and `ruff` for full verification.
- **Optional CLI:** Step 6 requires the standalone `sqlite3` CLI; all Python commands use Python's built-in `sqlite3` module.

```powershell
# 1. Create a virtual environment and install developer + test dependencies
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pip check

# 2. Run Ruff lint and formatting checks
.\.venv\Scripts\python.exe -m ruff check src tests
.\.venv\Scripts\python.exe -m ruff format --check src tests

# 3. Run the automated test suite with branch coverage (80 tests)
.\.venv\Scripts\python.exe -m pytest -q --cov=src --cov-branch --cov-report=term-missing

# 4. Run the pipeline twice to verify idempotency
.\.venv\Scripts\python.exe -m src.pipeline --as-of-date 2026-11-16
.\.venv\Scripts\python.exe -m src.pipeline --as-of-date 2026-11-16

# 5. Run the one-command verifier (isolated dual-run + integrity + SQL checks)
.\.venv\Scripts\python.exe -m src.verify --as-of-date 2026-11-16

# 6. (Optional, requires standalone sqlite3 CLI) Execute Part C SQL directly
sqlite3 -readonly output/warehouse.db ".read sql/analytics.sql"
```

---

## Runtime-Only Installation

To run the pipeline and verifier without installing test or lint packages:

```powershell
python -m venv .venv-runtime
.\.venv-runtime\Scripts\python.exe -m pip install -r requirements.txt
.\.venv-runtime\Scripts\python.exe -m pip check
.\.venv-runtime\Scripts\python.exe -m src.pipeline --as-of-date 2026-11-16
.\.venv-runtime\Scripts\python.exe -m src.verify --as-of-date 2026-11-16
```

For the proposed nightly production schedule, anomaly detection, alerting, and rule-change walkthroughs (Part D), see [`docs/decisions.md` §4–§5](docs/decisions.md#4-proposed-nightly-production-operations-part-d).

---

## Pipeline Architecture

```mermaid
flowchart LR
    Raw["data/raw/*.csv<br/>(5 CRM extracts)"] --> Extract["src/extract.py<br/>Header & zero-lead checks"]
    Extract --> Clean["src/clean.py & src/dedupe.py<br/>Normalize, dedupe, remap FKs,<br/>guard 0-survivor batches"]
    Clean --> Score["src/scoring.py<br/>Recency-weighted score + breakdown"]
    Score --> Route["src/routing.py<br/>12-stage precedence + actions & due dates"]
    Route --> Publish["src/load.py<br/>OS lock + mode=ro recovery +<br/>staging + manifest + SQLite commit"]
    Publish --> DB["output/warehouse.db<br/>Current tables + immutable snapshots"]
    Publish --> Queues["output/queues/*.csv<br/>9 team queues + suppressed.csv"]
    Publish --> Rejects["output/rejects.csv<br/>33 quarantined rows with reasons"]
```

---

## Data & Output Reference

- **Expected raw input headers** (validated in `src/extract.py`; reordered columns, UTF-8 BOM, and extra named columns are allowed):
  - `leads.csv`: `lead_id, first_name, last_name, email, phone, company, company_size, industry, country, source, lead_status, created_date, owner`
  - `activities.csv`: `activity_id, lead_id, activity_type, activity_date`
  - `opportunities.csv`: `opp_id, lead_id, stage, amount, close_date`
  - `orders.csv`: `order_id, lead_id, order_date, amount, contract_end_date`
  - `tickets.csv`: `ticket_id, lead_id, opened_date, status, severity`
- **Queue CSV fields (`output/queues/*.csv`):** Cleaned lead profile plus `lifecycle_stage`, `assigned_team`, `priority`, `lead_score`, `score_breakdown` (compact per-activity-type points reconciling to `lead_score`, or `none`), `is_customer`, `lifetime_value`, `latest_order_date`, `latest_contract_end_date`, `days_to_expiry`, `in_renewal_window`, `routing_reason`, `recommended_action`, `action_due_date` (ISO `YYYY-MM-DD`, blank for `suppressed.csv`), `as_of_date`, and `rule_version`.
- **Rejects CSV (`output/rejects.csv`):** `source_table, record_id, original_lead_id, reject_reason, raw_payload` (JSON). Sample rejection reasons: `missing_email`, `invalid_email_format`, `duplicate_activity_id`, `future_activity_date`, `orphan_or_rejected_lead_id`. If 100% of leads are rejected, live queues remain untouched and diagnostic rejects are written to `output/.failed_runs/`.
- **SQL analytics (`sql/analytics.sql`):** Questions 1–5 are the required Part C reports and default to the active published date in `lead_routing`. Stretch Query 6 compares two published dates in `fact_lead_lifecycle_snapshots` (returns rows only after two dates have been published).

---

## Repository Layout

| Path | Description |
|---|---|
| [`config/rules.yaml`](config/rules.yaml) | Externalized scoring weights, thresholds, proposed SLA offsets, `rule_version`, and `effective_date` |
| `data/raw/` | Unmodified synthetic CRM CSV extracts |
| [`docs/lifecycle_design.md`](docs/lifecycle_design.md) | **Part A:** 12 lifecycle stages, precedence rules, team ownership, and business assumptions |
| [`docs/decisions.md`](docs/decisions.md) | **Part D:** Data quality reconciliation, crash recovery, nightly production ops, and troubleshooting |
| [`sql/schema.sql`](sql/schema.sql) | SQLite warehouse DDL (dimensions, facts, immutable daily snapshots, rejects, run log) |
| [`sql/analytics.sql`](sql/analytics.sql) | **Part C:** All 5 analytics SQL queries with verified results + Service-held renewal breakdown |
| `src/` | Modular ETL code (`config`, `extract`, `clean`, `dedupe`, `scoring`, `routing`, `load`, `pipeline`, `verify`) |
| `tests/` | 80 `pytest` unit, header, effective-date, replay, zero-survivor, missing-DB, cross-cwd, kill, and SQL tests |
| `output/` | Generated SQLite warehouse, 10 team queue CSVs, and `rejects.csv` |
| [`pyproject.toml`](pyproject.toml) | Project metadata, runtime vs. dev dependency definitions, and `pytest` / `ruff` / `coverage` settings |
| [`.github/`](.github/) | Private GitHub Actions CI matrix, Dependabot schedule, PR template, and issue forms |
| [`CONTRIBUTING.md`](CONTRIBUTING.md) · [`SECURITY.md`](SECURITY.md) · [`CHANGELOG.md`](CHANGELOG.md) | Maintainer workflow, rule-change protocol, private data policy, and release history |
