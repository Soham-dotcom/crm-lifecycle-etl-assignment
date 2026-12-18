# Security & Data Handling Policy

## Private Repository & Synthetic Data Rules

- This repository and its synthetic CRM assignment datasets are **strictly private**. Do not mirror, publish, or upload the data, database files, or solution code to public repositories, gists, or public sharing services.
- Never commit secrets, API keys, `.env` files, or production customer PII.
- Keep raw record payloads out of console logs, CI logs, issue forms, and pull request descriptions. Quarantined payloads belong only in `output/rejects.csv`, `etl_rejects`, or isolated `output/.failed_runs/` diagnostic files on authorized storage.

## Reporting a Security or Data-Exposure Issue

Report suspected credential leaks, path-traversal issues, or unintended data exposure privately to the repository owner rather than opening a broad issue thread. Rotate any exposed secret immediately before investigating history cleanup.

## Dependency Maintenance

Runtime dependencies are intentionally minimal (`PyYAML` + Python's standard library). Review Dependabot updates monthly, batch routine updates, and require passing Ruff, pytest branch-coverage, and `src.verify` checks before merging.

## Redistribution & Licensing

Confirm ownership and permissions with Furnishka and the repository owner before granting external access or redistribution rights to assignment prompts or synthetic extracts.
