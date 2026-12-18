"""Extract raw CRM CSV files with strict header validation and row-count logging."""

from __future__ import annotations

import csv
import logging
from collections import Counter
from pathlib import Path
from typing import Dict, List, Tuple

logger = logging.getLogger(__name__)


class HeaderValidationError(ValueError):
    """Raised when a raw CSV file has missing, duplicate, or blank headers."""


class EmptyLeadsBatchError(ValueError):
    """Raised when leads.csv contains valid headers but zero data rows."""


RAW_FILES: Dict[str, str] = {
    "leads": "leads.csv",
    "activities": "activities.csv",
    "opportunities": "opportunities.csv",
    "orders": "orders.csv",
    "tickets": "tickets.csv",
}

EXPECTED_HEADERS: Dict[str, Tuple[str, ...]] = {
    "leads": (
        "lead_id",
        "first_name",
        "last_name",
        "email",
        "phone",
        "company",
        "company_size",
        "industry",
        "country",
        "source",
        "lead_status",
        "created_date",
        "owner",
    ),
    "activities": (
        "activity_id",
        "lead_id",
        "activity_type",
        "activity_date",
    ),
    "opportunities": (
        "opp_id",
        "lead_id",
        "stage",
        "amount",
        "close_date",
    ),
    "orders": (
        "order_id",
        "lead_id",
        "order_date",
        "amount",
        "contract_end_date",
    ),
    "tickets": (
        "ticket_id",
        "lead_id",
        "opened_date",
        "status",
        "severity",
    ),
}


def read_csv_rows(
    path: Path, expected_headers: Tuple[str, ...] | None = None
) -> List[Dict[str, str]]:
    """Read a UTF-8 CSV file after validating its header row.

    Allows reordered columns, UTF-8 BOM, and extra named columns.
    Fails on empty files, missing required columns, duplicate headers, or blank headers.
    """
    if not path.exists():
        raise FileNotFoundError(f"Required raw extract missing: {path}")

    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        fieldnames = reader.fieldnames

        if fieldnames is None or len(fieldnames) == 0:
            raise HeaderValidationError(f"{path.name}: file is empty or missing a header row")

        normalized = [name.strip() if name is not None else "" for name in fieldnames]

        if any(name == "" for name in normalized):
            blank_positions = [idx + 1 for idx, name in enumerate(normalized) if name == ""]
            raise HeaderValidationError(
                f"{path.name}: blank header name(s) at column position(s) {blank_positions}"
            )

        counts = Counter(normalized)
        duplicates = sorted(name for name, cnt in counts.items() if cnt > 1)
        if duplicates:
            raise HeaderValidationError(
                f"{path.name}: duplicate header(s): {', '.join(duplicates)}"
            )

        if expected_headers is not None:
            present = set(normalized)
            missing = [col for col in expected_headers if col not in present]
            if missing:
                raise HeaderValidationError(
                    f"{path.name}: missing required header(s): {', '.join(missing)}"
                )

        # Normalize whitespace around header names so row dicts align with expected keys
        reader.fieldnames = normalized
        return list(reader)


def extract_all(raw_dir: Path) -> Dict[str, List[Dict[str, str]]]:
    """Extract and header-validate all five CRM CSV extracts before any transform."""
    extracted: Dict[str, List[Dict[str, str]]] = {}
    for table_name, filename in RAW_FILES.items():
        rows = read_csv_rows(raw_dir / filename, expected_headers=EXPECTED_HEADERS[table_name])
        extracted[table_name] = rows
        logger.info("Extracted %-14s: %d rows", table_name, len(rows))

    if len(extracted["leads"]) == 0:
        raise EmptyLeadsBatchError(
            "leads.csv contains valid headers but zero data rows; refusing to publish a zero-lead batch."
        )

    return extracted
