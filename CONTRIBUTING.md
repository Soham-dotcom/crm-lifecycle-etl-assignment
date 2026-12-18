# Contributing Guide

Thank you for maintaining the **CRM Lifecycle ETL** repository. Follow these practices to keep routing decisions deterministic, recoverable, and auditable.

## 1. Environment Setup

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pip check
```

Runtime-only environments (`src.pipeline` and `src.verify`) need only `requirements.txt` (`PyYAML`):

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

## 2. Branching & Focused Commits

- Use short, descriptive branch names: `fix/<defect>`, `feat/<enhancement>`, `docs/<topic>`, or `rules/v<version>`.
- Keep reliability fixes, formatting changes, dependency updates, and rule-version updates in separate commits so reviewers can audit behavioral diffs independently.
- **Test first for defects:** Add a failing regression test that reproduces the bug before implementing the fix.

## 3. Required Local Checks Before Pushing

```powershell
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m ruff check src tests
.\.venv\Scripts\python.exe -m ruff format --check src tests
.\.venv\Scripts\python.exe -m pytest -q --cov=src --cov-branch --cov-report=term-missing
.\.venv\Scripts\python.exe -m src.verify --as-of-date 2026-11-16
```

## 4. Proposing a Business Rule Change

Never rewrite historical snapshots when business thresholds or weights change:

1. Bump `rule_version` in `config/rules.yaml` (distinct from repository git release tags) and set `effective_date` to the first run date where the new rule applies.
2. Compare the old and proposed rule sets on fixed inputs in an isolated test and document how many leads change stage or owning team.
3. Update `CHANGELOG.md`, `docs/lifecycle_design.md`, and `docs/decisions.md` if behavior or thresholds change.

## 5. Data Privacy Rules

- Keep this repository **private**.
- Never paste raw CRM payloads, credentials, or production extracts into commit messages, pull requests, issue descriptions, or CI logs. Use minimal synthetic examples (`L1`, `alex@example.com`).
