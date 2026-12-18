# CRM Lifecycle ETL Pipeline

A clean, deterministic, idempotent nightly ETL pipeline that ingests raw CRM extracts, resolves duplicate identities, quarantines unusable records with explicit reasons, scores engagement, classifies every clean lead into a single lifecycle stage, and routes it to one accountable team.

Built for the **Furnishka CRM Lifecycle ETL** technical assignment.

---

## Quickstart

Requires **Python 3.9+**.

```bash
# 1. Install minimal dependencies (PyYAML + pytest)
pip install -r requirements.txt

# 2. Run the pipeline for the reference date (2026-11-16)
python -m src.pipeline --as-of-date 2026-11-16

# 3. Run the automated test suite (49 tests)
python -m pytest -v
```

Re-running step 2 with the same `--as-of-date` is strictly **idempotent**: it produces byte-identical queue/reject CSVs and treats the already-published daily snapshot as a safe no-op.

---

## Architecture Overview

```text
data/raw/*.csv (5 extracts)
        │
        ▼
  src/extract.py     ── Validates file presence & logs input row counts
        │
        ▼
  src/clean.py       ── Normalizes dates, emails, phones, currency, countries, statuses
  src/dedupe.py      ── Deduplicates leads by email, remaps child FKs, quarantines rejects
        │
        ▼
  src/scoring.py     ── Config-driven recency-weighted activity scoring (config/rules.yaml)
  src/routing.py     ── 12-stage first-match-wins lifecycle & team routing engine
        │
        ▼
  src/load.py        ── Transactional SQLite load + immutable daily snapshots + atomic CSV exports
        │
        ├──▶ output/warehouse.db       (Relational tables + fact_lead_lifecycle_snapshots)
        ├──▶ output/queues/*.csv       (9 operational team queues + suppressed.csv audit queue)
        └──▶ output/rejects.csv        (All quarantined rows with source, ID, reason & raw JSON)
```

---

## Verified Summary (`as_of_date = 2026-11-16`, `rule_version = 1.0.0`)

### Row Reconciliation
| Source | Input | Accepted | Merged | Rejected |
|---|---:|---:|---:|---:|
| `leads.csv` | 259 | 240 | 10 | 9 |
| `activities.csv` | 963 | 942 | 0 | 21 |
| `opportunities.csv` | 99 | 99 | 0 | 0 |
| `orders.csv` | 68 | 66 | 0 | 2 |
| `tickets.csv` | 82 | 81 | 0 | 1 |

### Key Analytics Highlights (see [`sql/analytics.sql`](sql/analytics.sql) for full queries & tables)
- **Surviving leads routed:** `240` (`229` actionable across 9 operational teams + `11` suppressed audit leads).
- **Renewal window LTV (0–60 days):** `12` customers totaling **`$423,000`** (`9` owned by Renewals worth `$298,000`; `3` held by Service for urgent tickets worth `$125,000`).
- **Top SQL-or-better acquisition source:** **Paid Search** (`23 / 34 = 67.65%`), followed by Trade Show (`66.67%`) and Referral (`61.76%`).
- **Customers with high-severity unresolved tickets:** `7` customers, led by `L0118` (`$120,000` LTV).

---

## Repository Layout

| Path | Description |
|---|---|
| `config/rules.yaml` | Externalized scoring weights, thresholds, `rule_version`, and `effective_date` |
| `data/raw/` | Provided synthetic CRM CSV extracts |
| `docs/lifecycle_design.md` | **Part A:** Lifecycle stages, precedence, team ownership, and business assumptions |
| `docs/decisions.md` | **Part D:** Data quality audit, trade-offs, nightly ops, and non-destructive rule versioning |
| `sql/schema.sql` | SQLite warehouse DDL (dimensions, facts, snapshots, rejects, run log) |
| `sql/analytics.sql` | **Part C:** All 5 analytics SQL queries with verified results (+ snapshot comparison query) |
| `src/` | Modular ETL code (`config`, `extract`, `clean`, `dedupe`, `scoring`, `routing`, `load`, `pipeline`) |
| `tests/` | `pytest` unit, boundary, end-to-end idempotency, and rule-change tests |
| `output/` | Generated SQLite warehouse, 10 team queue CSVs, and `rejects.csv` |
