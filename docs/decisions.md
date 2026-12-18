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

## 2. Batch Guards, Writer Locking, Commit Boundary & Crash Recovery (Implemented Today)

### Zero-Survivor Batch Protection & Failed-Batch Reports
Header checks alone do not catch a batch where every email or date is corrupted. Immediately after `clean_and_dedupe_leads`, `src/pipeline.py` checks `len(leads) == 0`:
- If zero leads survive cleaning, the run aborts **before** scoring, opening SQLite, or touching live queues, raising `EmptyLeadsBatchError` with `as_of_date`, `input` and `rejected` counts, and a reason summary (never printing raw payloads to console/CI logs).
- Rejected lead rows are written to an isolated diagnostic file (`output/.failed_runs/failed_leads_<as_of_date>.csv`, excluded from git and live queues) for **Data Operations** to triage with upstream CRM owners.

### OS-Level Writer Lock & Cross-Directory Path Normalization
`src/load.py` resolves `output_dir` and `db_path` to absolute paths once at entry and acquires a non-blocking OS handle lock (`msvcrt.locking` on Windows; `fcntl.flock` on Linux/macOS) on stable `output/.etl.lock` for the full recovery and publication cycle:
- Competing live writers fail immediately with `ConcurrentWriterError` without altering outputs.
- If a worker terminates abruptly, the OS releases the handle lock automatically; the lock file remains on disk (never unlinked) so two processes cannot lock different inodes simultaneously.
- Because all staging, backup, manifest, and target paths are derived from resolved `output_dir` (and legacy relative manifest paths are reconstructed strictly from the validated destination root + `run_id` + known export filenames), an operator or scheduler can safely retry from **any working directory** by passing the target `--output-dir` and `--db-path`.

### Isolated Publication vs. Cleanup & Missing-Warehouse Protection
1. **Startup recovery (`recover_unfinished_publication`):** Under the OS lock, if `output/.publish_manifest.json` exists, `_verify_run_commit_state` opens the recorded database in SQLite **read-only existing-file mode (`mode=ro`)**—which can never silently create a replacement database. Because schema initialization always creates `etl_runs` before any manifest is written, a missing database file or missing `etl_runs` table during pending recovery is treated as **`unverifiable`**, blocking rollback and preserving live CSVs and recovery evidence until database access is restored.
2. **Pre-commit publication:** All 11 CSVs are staged in `output/.staging_<run_id>/` and validated before `BEGIN IMMEDIATE` stages SQLite updates, backs up live CSVs into `output/.backup_<run_id>/`, writes `.publish_manifest.json`, replaces all 11 live CSVs, and commits SQLite.
3. **Commit-boundary resolution:**
   - **Confirmed uncommitted** (existing DB & `etl_runs` readable, `run_id` absent): roll back pending writes, restore prior CSVs, delete only files newly introduced by the failed run, and exit nonzero.
   - **Confirmed committed** (`run_id` recorded with `status = 'SUCCESS'`): keep all published CSVs; post-commit cleanup runs in an isolated phase so a cleanup error logs `cleanup_warning`, succeeds, and resumes on the next run.
   - **Outcome unverifiable:** preserve all live files and recovery artifacts and raise `PublicationError` with `run_id` and expected `db_path`.
4. **Concurrent reader contract:** Independent CSVs and SQLite cannot switch instantaneously for arbitrary readers, and `.etl.lock` remains on disk while idle. Downstream consumers must wait for the publisher's orchestrator completion signal or acquire a shared reader guard rather than polling for lock-file absence.

---

## 3. Rule Effective Dates & Historical Replay Protection (Implemented Today)

- **Effective-date enforcement:** `as_of_date < rules.effective_date` fails immediately (`RuleEffectiveDateError`) on both fresh and existing warehouses.
- **Historical replay rules:** Replaying an older published date (`as_of_date < latest`) returns a read-only `historical_replay_noop` on an exact snapshot match, leaving live queues on the latest date. Conflicting or unpublished older dates fail (`SnapshotConflictError` / `HistoricalReplayError`); reconstruct historical dates using archived inputs/rules and a separate `--output-dir` and `--db-path`.

---

## 4. Proposed Nightly Production Operations (Part D)

*(Note: `.github/workflows/ci.yml` runs code lint, tests, and verification on repository pushes and pull requests. The section below describes the **proposed nightly production process** for running this pipeline against live CRM extracts, clearly distinguished from the checks already implemented in code above.)*

### Nightly Schedule, Input Arrival & Archival (Proposed)
1. **Schedule & `--as-of-date`:** Trigger nightly at **02:00 UTC** via an orchestrator (e.g., Airflow or Dagster), passing the scheduled UTC business date explicitly as `--as-of-date YYYY-MM-DD` (never reading the system clock; `2026-11-16` remains the reproducible assignment reference date).
2. **Pre-execution gates:** An upstream file-arrival sensor waits for all five extracts (`leads.csv`, `activities.csv`, `opportunities.csv`, `orders.csv`, `tickets.csv`) and a producer manifest/checksum stamped for the same business date. Before invoking transformation, the job verifies extract freshness, file completeness, and required headers (`src/extract.py`).
3. **Immutable input archival:** Archive the five raw extracts alongside the exact `config/rules.yaml` (`rule_version`) used for that date (e.g., `s3://furnishka-crm-archive/as_of_date=YYYY-MM-DD/rule_version=X.Y.Z/`) so any past decision can be audited or reconstructed in an isolated destination.

### Detecting a Bad Run: Hard Failures vs. Silent Anomalies
- **Hard failures (implemented in code — nonzero exit before live publication):**
  - Missing extract file (`FileNotFoundError`), missing/duplicate/blank header (`HeaderValidationError`), zero raw leads or zero surviving leads after cleaning (`EmptyLeadsBatchError`), premature rule version (`RuleEffectiveDateError`), row reconciliation mismatch (`input != accepted + merged + rejected`), SQLite foreign-key violation, staged CSV lead-membership/uniqueness mismatch, or uncertain commit state (`PublicationError`).
- **Missed-run SLA & silent statistical anomalies (proposed orchestrator post-checks before releasing downstream queues):**
  - **Missed-run cutoff:** Verify at **03:00 UTC** that `etl_runs` contains a `status = 'SUCCESS'` record whose `as_of_date` matches the scheduled business date and that `lead_routing` reflects that active date.
  - **Statistical drift gates** *(proposed thresholds to confirm with business stakeholders)*: Compare `etl_runs.counts_json` against the trailing 7-day baseline of successful runs and hold downstream dispatch if:
    - Any table's rejection rate exceeds **2× its 7-day rolling baseline** (or `> 5%` of leads / `> 10%` of activities).
    - Total active customer count (`is_customer = 1`) or renewal-window LTV drops by **`> 10%`** day-over-day.
    - A normally populated operational queue (such as **Service** or **Renewals**) unexpectedly drops to **`0` rows**, or any single lifecycle stage shifts by **`> 15%`** without a scheduled `rule_version` bump.

### Notifications, Quarantine & Retry Policy (Proposed)
- **Who is notified:** Page/alert **Data Operations** (PagerDuty + `#crm-data-alerts` Slack) on any nonzero pipeline exit, missed **03:00 UTC** completion cutoff, or statistical drift alert. Copy **CRM / RevOps** when an anomaly holds queue delivery past 03:30 UTC.
- **Downstream gating:** Downstream CRM sync and automated outreach workflows depend on both the pipeline task succeeding **and** the post-run anomaly check passing. If an anomaly fires, downstream sync is paused so sales/marketing teams continue working from the prior validated CRM state while Data Ops investigates.
- **Retry policy:**
  - *Transient infrastructure errors* (e.g., temporary storage/network mount hiccup, `ConcurrentWriterError`): orchestrator retries automatically up to **2 times** with a **10-minute backoff**; startup manifest recovery repairs any interrupted write safely.
  - *Data, header, or drift failures* (`HeaderValidationError`, `EmptyLeadsBatchError`, `RuleEffectiveDateError`, statistical anomaly): **do not auto-retry**; preserve `.publish_manifest.json`, `.backup_*`, and `.failed_runs/`, diagnose the upstream extract, and rerun manually once fixed.

### Operational Scenario Walkthroughs
1. **Missing extract (`orders.csv` absent at 02:00 UTC):**
   - *Detection:* The arrival sensor holds the run until the **03:00 UTC** SLA monitor alerts Data Operations (and if invoked directly, `extract_all` exits nonzero with `FileNotFoundError: orders.csv` before opening SQLite or staging files).
   - *History & recovery:* Prior live queues, `lead_routing`, and `fact_lead_lifecycle_snapshots` remain completely untouched. Once the upstream job delivers `orders.csv`, Data Ops triggers the `as_of_date` run normally.
2. **Successful exit (`0`) with a suspicious drop in customers:**
   - *Detection:* Suppose an upstream CRM filter bug exports `orders.csv` with valid headers and 3 valid rows instead of 68. The pipeline reconciles `3` orders cleanly and exits `0`, publishing to the staging/warehouse boundary—**but** the proposed post-run drift gate sees customer count drop from `62` to `3` (`-95%` vs. the 7-day baseline) and **blocks downstream CRM/email ingestion** while paging Data Ops.
   - *History & recovery:* Prior dates' rows in `fact_lead_lifecycle_snapshots` remain 100% intact. Because immutable snapshots block silently overwriting an already-published `as_of_date` with conflicting decisions (`SnapshotConflictError`), Data Ops either rebuilds the warehouse from the previous night's backup/archived snapshots plus the corrected extract before downstream release, or publishes a documented corrective snapshot policy—ensuring bad commercial outreach never reaches customers.
3. **Rule change (`SQL` score threshold moves from `60` to `70`):**
   - *Rollout:* Simulate `v1.0.0` vs. `v1.1.0` on fixed inputs first (on `2026-11-16`, exactly **14 leads** shift from `Sales-qualified lead (SQL)` to `Marketing-qualified lead (MQL)`). Commit `config/rules.yaml` with `rule_version: "1.1.0"`, `effective_date: "2026-11-17"`, and `sql_score: 70`.
   - *History preservation:* `RuleEffectiveDateError` prevents `v1.1.0` from ever running against dates `< 2026-11-17`. On `2026-11-17`, `fact_lead_lifecycle_snapshots` records new decisions under `rule_version = '1.1.0'` while every `2026-11-16` snapshot row remains permanently recorded under `rule_version = '1.0.0'`.

---

## 5. Operational Troubleshooting Runbook (Implemented Behavior)

| Failure / Symptom | Preserved State | Operator Action | Retry Verification Check |
|---|---|---|---|
| `EmptyLeadsBatchError` (`0` raw rows or `0` surviving leads) | Prior live tables, snapshots, and all 11 CSVs untouched; isolated rejects saved to `output/.failed_runs/failed_leads_<date>.csv`. | Data Ops inspects `.failed_runs/` reason summary (without pasting raw payloads into chat/tickets), fixes upstream CRM export, and reruns. | Exit code `0`, `routed_leads > 0`, and `python -m src.verify --as-of-date <date>` passes. |
| `PublicationError` (cannot verify durable commit state / missing DB) | Live CSVs, `.publish_manifest.json`, `.backup_*`, and `.staging_*` preserved; `mode=ro` prevented creating an empty DB. | **Do not** delete `.publish_manifest.json` or `.backup_*`. Restore filesystem/mount access to the recorded `--db-path`, then rerun. | Rerun logs `cleaned_committed` or `rolled_back_uncommitted`, `.publish_manifest.json` is removed, and live CSV dates match `lead_routing`. |
| Interrupted worker / retry from a different working directory | `.publish_manifest.json` and `.backup_*` sit inside `output_dir`; lock handle released by OS on process exit. | Rerun from any working directory passing the exact `--output-dir` and `--db-path` of the target destination. | Zero files written in caller's cwd, `.publish_manifest.json` cleared, and `etl_runs` records `SUCCESS`. |
| `PublicationError` (ambiguous manifest destination) | Live files and recovery artifacts preserved untouched. | Check `.publish_manifest.json` for recorded `output_dir` and `db_path`; retry with matching paths instead of pointing a new DB at an in-recovery output folder. | Recovery completes cleanly and `PRAGMA integrity_check` returns `ok`. |
| `ConcurrentWriterError` | Active publisher continues undisturbed; competing run makes zero writes. | Wait for the active job to finish; check scheduler concurrency settings. | Subsequent single-writer run exits `0`. |
| `HeaderValidationError` | Prior live warehouse and queues untouched. | Align upstream CSV headers with `EXPECTED_HEADERS` in `src/extract.py` and rerun. | `Extracted ...` logs appear for all 5 sources and pipeline exits `0`. |
| `RuleEffectiveDateError` | Zero database or file writes. | Use the intended `--as-of-date` or pass `--config` pointing to the archived `rules.yaml` effective on that date. | `rule_version` in `lead_routing` matches expected effective rules. |
