# Engineering Decisions, Reliability & Production Operations (Part D)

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

## 2. Publication Boundary, Rollback & Concurrent Readers

Replacing one CSV atomically only protects that single file. To keep all 11 CSV exports and SQLite consistent across failures:

1. **Writer serialization:** `src/load.py` acquires an exclusive lock file (`output/.etl.lock` via `O_CREAT | O_EXCL`) before touching the warehouse or live files; competing writers fail immediately with `ConcurrentWriterError`.
2. **Startup recovery:** Under the writer lock, any leftover `.publish_manifest.json` is inspected first. If its `run_id` is already committed (`status = 'SUCCESS'`) in `etl_runs`, cleanup finishes; otherwise backed-up live files are restored and newly created files from the failed run are removed before retrying. If restoration itself fails, recovery material is preserved for operator intervention.
3. **Stage and validate first:** All 10 queue CSVs and `rejects.csv` are written into a unique `.staging_<run_id>/` directory on the output volume and validated (headers, exact surviving `lead_id` membership, unique assignments, non-empty reasons, matching `as_of_date`, and reject count) before any live file is touched.
4. **Coordinated publication:** SQLite schema is initialized before `BEGIN IMMEDIATE`. Inside the open transaction, current tables, snapshots, and the `etl_runs` row (carrying `run_id`) are staged. Existing live CSVs are backed up to `.backup_<run_id>/` and recorded in `.publish_manifest.json` (including which targets were previously absent). All 11 staged CSVs replace the live targets, then SQLite commits, and finally recovery artifacts are cleaned up.
5. **Failure rollback:** Any exception during file replacement or DB commit rolls back SQLite and restores all replaced live CSVs (deleting files newly created by the failed run), exiting nonzero with the failed step logged.
6. **Concurrent reader caveat:** Independent file paths and SQLite cannot switch instantaneously for arbitrary external readers. Downstream consumers must wait for publication to finish (e.g., orchestrator dependency or polling for absence of `.etl.lock` / `.publish_manifest.json`) rather than reading mid-publish.

---

## 3. Rule Effective Dates, Historical Replays & Non-Destructive Rule Changes

- **Effective-date enforcement:** `validate_rule_effective_date` rejects any run where `as_of_date < rules.effective_date` immediately after loading `config/rules.yaml`, preventing future rules from leaking into earlier dates on either a fresh or existing warehouse.
- **Immutable daily snapshots (`fact_lead_lifecycle_snapshots`):** Keyed by `(as_of_date, lead_id)`, recording `rule_version`, score, stage, team, priority, and reason.
  - **Newer date (`as_of_date > latest`):** Publishes a new snapshot and refreshes live tables and queues.
  - **Latest date (`as_of_date == latest`):** An identical replay preserves the snapshot (`replayed_noop`) and regenerates live exports (e.g., if a CSV was deleted); a conflicting replay raises `SnapshotConflictError`.
  - **Older date (`as_of_date < latest`):** An exact match against the stored snapshot returns a read-only `historical_replay_noop` **without** touching `lead_routing` or live CSVs. A conflicting or previously unpublished older date is rejected (`SnapshotConflictError` / `HistoricalReplayError`) in the live destination.
- **Historical reconstruction:** To reproduce or backfill an older date independently, run with archived raw extracts and archived `rules.yaml` pointed at a separate `--output-dir` and `--db-path`.
- **Rule change workflow (`60 → 70` SQL threshold):** Bump `rule_version` (`1.0.0 → 1.1.0`) and set `effective_date` to the rollout date (`2026-11-17`). Because `sql_score` controls both SQL entry and the MQL upper bound, both move atomically. In-memory simulation on `2026-11-16` confirms exactly **14 leads** shift from SQL to MQL, while publishing `v1.1.0` on `2026-11-17` leaves every `2026-11-16` snapshot row untouched.

---

## 4. Nightly Operations: Implemented Checks vs. Proposed Production Monitoring

### Implemented Today (Fail-Fast Gates in Code)
- **Schema & batch gates:** Strict CSV header validation (missing, duplicate, blank headers; empty files) and zero-lead batch rejection (`HeaderValidationError`, `EmptyLeadsBatchError`).
- **Rule & history gates:** `RuleEffectiveDateError`, `SnapshotConflictError`, `HistoricalReplayError`.
- **Integrity & reconciliation gates:** `input == accepted + merged + rejected` per source, SQLite `PRAGMA foreign_keys = ON`, staged CSV membership/uniqueness validation, and `python -m src.verify --as-of-date <date>` (dual-run byte-for-byte idempotency, `PRAGMA integrity_check`, `PRAGMA foreign_key_check`, score-breakdown reconciliation, and SQL checks).

### Proposed for Nightly Production Deployment
- **Scheduling & archival:** Trigger nightly (e.g., 02:00 UTC via Airflow/Dagster) after a file-arrival sensor confirms all 5 extracts + checksum manifest have landed. Archive raw extracts and `rules.yaml` per `as_of_date` in immutable object storage.
- **Soft anomaly alerting:** Alert on-call (Slack/PagerDuty) if reject rates spike above 7-day rolling baselines (`> 5%` leads or `> 10%` activities), if any stage swings `> 15%` day-over-day without a `rule_version` change, or if a normally active queue (`Service`, `Renewals`) drops to 0 rows.
- **Queue enrichment schema evolution:** `recommended_action`, `action_due_date`, and `score_breakdown` are currently queue-only enrichments to avoid rewriting the shipped snapshot schema; if historical reporting on actions/deadlines is later required, add a versioned schema migration tested against existing warehouse files.
- **Future enhancements:** Incremental/CDC ingestion, CRM write-back API integration, and account-level domain hierarchy rollups.
