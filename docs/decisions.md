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

## 2. Writer Locking, Commit Boundary & Crash Recovery

### OS-Level Writer Lock
`src/load.py::destination_lock` acquires a non-blocking OS lock on an open file handle (`msvcrt.locking` on Windows; `fcntl.flock` on Linux/macOS) against a stable path (`output/.etl.lock`) for the entire recovery and publication cycle:
- If another live process holds the lock, acquisition fails immediately with `ConcurrentWriterError` without modifying any outputs.
- If a worker terminates abruptly (e.g., `SIGKILL` / `TerminateProcess`), the OS releases the handle lock automatically. The lock file is intentionally kept on disk (not unlinked) so competing processes cannot lock different inodes simultaneously; a leftover file alone never establishes ownership.
- **Upgrade note:** Stop any workers using an older lock-file implementation before upgrading to handle-based locking.

### Isolated Publication vs. Cleanup Phases
1. **Startup recovery:** Under the OS lock, `recover_unfinished_publication` inspects `output/.publish_manifest.json` (which records `run_id`, `output_dir`, `db_path`, staging/backup paths, and per-target `was_absent` flags). If the manifest points to a different `output_dir` or `--db-path`, recovery stops with `PublicationError` and preserves evidence.
2. **Stage & validate:** All 10 queue CSVs and `rejects.csv` are written into `output/.staging_<run_id>/` and validated (headers, exact surviving `lead_id` membership, unique assignments, non-empty reasons, matching `as_of_date`, and reject count) before any live file is touched.
3. **Pre-commit phase:** SQLite schema is initialized before `BEGIN IMMEDIATE`. Current tables, snapshots, and `etl_runs` (with `run_id`) are staged inside the open transaction. Existing live CSVs are backed up to `output/.backup_<run_id>/` and `.publish_manifest.json` is written atomically. All 11 staged CSVs replace the live targets, then SQLite commits.
4. **Commit-boundary resolution:** On any exception during publication, a **fresh SQLite connection** checks whether `run_id` is durably recorded with `status = 'SUCCESS'` in `etl_runs`:
   - **Confirmed uncommitted:** Roll back pending writes, restore prior live CSVs, remove only files newly created by the failed run (preserving recovery material if restoration fails), and exit nonzero.
   - **Confirmed committed:** Keep all published CSVs—never roll them back to an earlier date. Cleanup runs in a separate post-commit phase; a transient cleanup error logs a warning (`cleanup_warning`), succeeds, and resumes idempotently on the next run.
   - **Outcome unverifiable:** Preserve live files and recovery material, block further writes, and raise an explicit `PublicationError` with `run_id` and next steps.
5. **Concurrent reader contract:** Independent CSV files and SQLite cannot switch instantaneously for arbitrary readers. Because `.etl.lock` may remain on disk while idle, downstream consumers should wait for the publisher's completion signal (orchestrator task dependency) or acquire an agreed reader guard rather than polling for lock-file absence.

---

## 3. Rule Effective Dates, Historical Replays & Non-Destructive Rule Changes

- **Effective-date enforcement:** `validate_rule_effective_date` rejects any run where `as_of_date < rules.effective_date` immediately after loading `config/rules.yaml`, on both fresh and existing warehouses.
- **Immutable daily snapshots (`fact_lead_lifecycle_snapshots`):**
  - **Newer date (`as_of_date > latest`):** Publishes a new snapshot and refreshes live tables and queues.
  - **Latest date (`as_of_date == latest`):** Identical replay preserves the snapshot (`replayed_noop`) and regenerates missing exports; conflicting replay raises `SnapshotConflictError`.
  - **Older date (`as_of_date < latest`):** Exact match returns a read-only `historical_replay_noop` without touching live tables or CSVs. Unpublished or conflicting older dates are rejected in the live destination (`HistoricalReplayError` / `SnapshotConflictError`); use archived extracts and rules with a separate `--output-dir` and `--db-path` for historical reconstruction.
- **Rule change workflow (`60 → 70` SQL threshold):** Bump `rule_version` (`1.0.0 → 1.1.0`), set `effective_date` to the rollout date (`2026-11-17`), verify impact on fixed inputs (14 leads shift SQL → MQL on `2026-11-16`), and publish from `2026-11-17` onward while keeping earlier snapshots untouched.

---

## 4. Operational Troubleshooting & Monitoring

| Symptom / Error | Likely Cause | Operator Action |
|---|---|---|
| `ConcurrentWriterError` | Another live publisher holds the OS lock on `output/.etl.lock`. | Wait for the active job to finish; verify no hung process holds the handle before retrying. |
| Interrupted publication (`.publish_manifest.json` present) | Worker stopped mid-publish or cleanup failed after commit. | Simply re-run with the same `--output-dir` and `--db-path`; startup recovery rolls back uncommitted runs or finishes cleanup for committed runs. |
| `PublicationError` (uncertain commit / ambiguous destination) | DB unreadable during commit check, or `--db-path` differs from recorded manifest. | Do **not** delete `.publish_manifest.json` or `.backup_*`. Inspect the recorded database for `run_id` in `etl_runs`, then retry with the exact recorded `--db-path`. |
| `HeaderValidationError` / `EmptyLeadsBatchError` | Upstream CRM renamed/dropped a column or exported 0 leads. | Prior live outputs are untouched. Fix the upstream extract and rerun. |
| `RuleEffectiveDateError` | `as_of_date < rules.effective_date`. | Pass the intended `--as-of-date` or select the archived `rules.yaml` active for that date. |

### Implemented Checks vs. Proposed Nightly Monitoring
- **Implemented today:** Strict header and zero-lead validation, effective-date enforcement, OS writer lock, commit-safe recovery, row reconciliation (`input = accepted + merged + rejected`), SQLite `PRAGMA foreign_keys = ON`, and `python -m src.verify --as-of-date <date>` (dual-run byte-for-byte idempotency, integrity/FK checks, score-breakdown reconciliation, and SQL verification).
- **Proposed for production:** Nightly orchestration (Airflow/Dagster) triggered after all 5 extracts + checksum manifest arrive; immutable archival of raw extracts and `rules.yaml` per date; soft anomaly alerts (reject rate `> 5%` leads or `> 10%` activities, `> 15%` single-day stage swing without a `rule_version` bump, or an active queue dropping to 0 rows).
