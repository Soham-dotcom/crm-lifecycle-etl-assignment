## Summary of Change
<!-- Briefly describe what changed and why. Do NOT paste raw CRM payloads or personal data. -->

## Business & Routing Impact
- [ ] No change to `2026-11-16` baseline routing, scores, or SQL answers
- [ ] Intentional rule/schema change (state `rule_version`, `effective_date`, and affected lead counts below)

## Verification Evidence
- [ ] `python -m ruff check src tests` passes
- [ ] `python -m ruff format --check src tests` passes
- [ ] `python -m pytest -q --cov=src --cov-branch` passes (regression test included)
- [ ] `python -m src.verify --as-of-date 2026-11-16` passes

## Compatibility & Rollback
<!-- Note any database schema, manifest, or queue CSV column changes and how to roll back safely. -->
