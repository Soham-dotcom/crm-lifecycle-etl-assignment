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

## 2. Batch Guards, Writer Locking, Commit Boundary & Crash Recovery

### Zero-Survivor Batch Protection & Failed-Batch Reports
Header checks alone do not catch a batch where every email or date is corrupted. Immediately after `clean_and_dedupe_leads`, `src/pipeline.py` checks `len(leads) == 0`:
- If zero leads survive cleaning, the run aborts **before** scoring, opening SQLite, or touching live queues, raising `EmptyLeadsBatchError` with `as_of_date`, `input` and `rejected` counts, and a reason summary (never printing raw payloads to console/CI logs).
- Rejected lead rows are written to an isolated diagnostic file (`output/.failed_runs/failed_leads_<as_of_date>.csv`, excluded from git and live queues) for the CRM / Data Operations owner to triage with upstream source owners.

### OS-Level Writer Lock & Normalized Paths
`src/load.py` resolves `output_dir` and `db_path` to absolute paths once at entry and acquires a non-blocking OS handle lock (`msvcrt.locking` on Windows; `fcntl.flock` on Linux/macOS) on stable `output/.etl.lock` for the full recovery and publication cycle:
- Competing live writers fail immediately with `ConcurrentWriterError` without altering outputs.
- If a worker terminates abruptly, the OS releases the handle lock automatically; the lock file stays on disk (never unlinked) so two processes cannot lock different inodes simultaneously.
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

## 3. Rule Effective Dates, Historical Replays & Routine Maintenance

- **Effective-date enforcement:** `as_of_date < rules.effective_date` fails immediately (`RuleEffectiveDateError`) on both fresh and existing warehouses.
- **Historical replay rules:** Replaying an older published date (`as_of_date < latest`) returns a read-only `historical_replay_noop` on an exact snapshot match, leaving live queues on the latest date. Conflicting or unpublished older dates fail (`SnapshotConflictError` / `HistoricalReplayError`); reconstruct historical dates using archived inputs/rules and a separate `--output-dir` and `--db-path`.
- **Routine maintenance:** For every rule change (e.g., SQL threshold `60 → 70`, moving 14 leads SQL → MQL on `2026-11-16`), simulate old vs. proposed rules on fixed inputs, bump `rule_version` and `effective_date`, verify historical snapshots remain unchanged, review Dependabot updates monthly, and rehearse crash/missing-DB recovery whenever modifying `src/load.py`.

---

## 4. Operational Troubleshooting Runbook

| Failure / Symptom | Preserved State | Operator Action | Retry Verification Check |
|---|---|---|---|
| `EmptyLeadsBatchError` (`0` raw rows or `0` surviving leads) | Prior live tables, snapshots, and all 11 CSVs untouched; isolated rejects saved to `output/.failed_runs/failed_leads_<date>.csv`. | Data Ops inspects `.failed_runs/` reason summary (without pasting raw payloads into chat/tickets), fixes upstream CRM export, and reruns. | Exit code `0`, `routed_leads > 0`, and `python -m src.verify --as-of-date <date>` passes. |
| `PublicationError` (cannot verify durable commit state / missing DB) | Live CSVs, `.publish_manifest.json`, `.backup_*`, and `.staging_*` preserved; `mode=ro` prevented creating an empty DB. | **Do not** delete `.publish_manifest.json` or `.backup_*`. Restore filesystem/mount access to the recorded `--db-path`, then rerun. | Rerun logs `cleaned_committed` or `rolled_back_uncommitted`, `.publish_manifest.json` is removed, and live CSV dates match `lead_routing`. |
| Interrupted worker / retry from a different working directory | `.publish_manifest.json` and `.backup_*` sit inside `output_dir`; lock handle released by OS on process exit. | Rerun from any working directory passing the exact `--output-dir` and `--db-path` of the target destination. | Zero files written in caller's cwd, `.publish_manifest.json` cleared, and `etl_runs` records `SUCCESS`. |
| `PublicationError` (ambiguous manifest destination) | Live files and recovery artifacts preserved untouched. | Check `.publish_manifest.json` for recorded `output_dir` and `db_path`; retry with matching paths instead of pointing a new DB at an in-recovery output folder. | Recovery completes cleanly and `PRAGMA integrity_check` returns `ok`. |
| `ConcurrentWriterError` | Active publisher continues undisturbed; competing run makes zero writes. | Wait for the active job to finish; check scheduler concurrency settings. | Subsequent single-writer run exits `0`. |
| `HeaderValidationError` | Prior live warehouse and queues untouched. | Align upstream CSV headers with `EXPECTED_HEADERS` in `src/extract.py` and rerun. | `Extracted ...` logs appear for all 5 sources and pipeline exits `0`. |
| `RuleEffectiveDateError` | Zero database or file writes. | Use the intended `--as-of-date` or pass `--config` pointing to the archived `rules.yaml` effective on that date. | `rule_version` in `lead_routing` matches expected effective rules. |
