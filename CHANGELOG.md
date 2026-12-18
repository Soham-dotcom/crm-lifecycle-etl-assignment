# Changelog

All notable codebase and operational changes are documented here.
*Note:* Software release versions below track pipeline code/tooling and are distinct from business routing `rule_version` and `effective_date` in `config/rules.yaml`.

## [Unreleased]

- Ongoing repository maintenance and monthly dependency review.

## [1.2.1] - 2026-12-18

### Fixed
- Pin `ubuntu-24.04` for the Linux Python 3.9 CI job while retaining `ubuntu-latest` for Python 3.13 and `windows-latest` for Python 3.9/3.13, resolving Python 3.9 binary availability on Ubuntu 26.04.
- Upgrade pinned `actions/checkout` (`v7.0.1`) and `actions/setup-python` (`v7.1.0`) to official Node 24 commits, eliminating Node 20 runtime deprecation warnings.

### Changed
- Keep `requirements.txt` strictly runtime-only (`PyYAML`) and move `pytest` alongside `pytest-cov` and `ruff` in `requirements-dev.txt`, aligned with `pyproject.toml` and `README.md`.
- Expand Part D nightly production operations in `docs/decisions.md` (02:00 UTC schedule, 03:00 UTC SLA cutoff, hard vs. silent anomaly thresholds, notification/retry policy, and scenario walkthroughs).

## [1.2.0] - 2026-12-18

### Fixed
- Block 100%-rejected (`0` surviving lead) batches immediately after lead cleaning (`EmptyLeadsBatchError`), writing isolated diagnostics to `output/.failed_runs/` without emptying live queues.
- Treat missing warehouse files or missing `etl_runs` tables during pending manifest recovery as `unverifiable` using SQLite `mode=ro`, preserving live CSVs and recovery evidence until database access is restored.
- Normalize `output_dir` and `db_path` once at publication/recovery entry so retries from a different working directory succeed cleanly, with safe path-bounded reconstruction for legacy manifests.
- Replace file-creation locking with a non-blocking OS handle lock (`msvcrt.locking` / `fcntl.flock`) on `output/.etl.lock` and isolate post-commit cleanup from pre-commit rollback.
- Use zero-safe `COUNT(CASE ...)` in Question 3 renewal-window SQL and format undefined percentages as `N/A` in `src.verify`.

### Added
- `pyproject.toml`, `requirements-dev.txt`, `.editorconfig`, `.gitattributes`, Ruff formatting/lint checks, `pytest-cov` branch coverage, private GitHub Actions CI, Dependabot, `CONTRIBUTING.md`, `SECURITY.md`, and issue/PR templates.
- Direct execution tests for `sql/analytics.sql` (`tests/test_analytics_sql.py`).

## [1.1.0] - 2026-12-18

### Added
- Strict CSV header validation (`HeaderValidationError`), zero-lead raw extract guard, and `as_of_date >= rules.effective_date` enforcement (`RuleEffectiveDateError`).
- Historical replay protection (`historical_replay_noop` / `HistoricalReplayError`) keeping older replays away from live queues.
- Queue enrichments (`recommended_action`, `action_due_date`, `score_breakdown`), Service-held renewal LTV share in Question 3, and one-command verifier (`python -m src.verify`).

## [1.0.0] - 2026-12-18

### Added
- Initial CRM Lifecycle ETL pipeline (`extract`, `clean`, `dedupe`, `scoring`, `routing`, `load`, `pipeline`), SQLite warehouse schema with immutable daily snapshots, Part A/D documentation, Part C SQL analytics, and automated `pytest` suite (`rules.yaml` `rule_version: 1.0.0`, `effective_date: 2026-11-16`).
