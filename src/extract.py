"""Extract raw CRM CSV files with strict presence checks and row-count logging."""

from __future__ import annotations

import csv
import logging
from pathlib import Path
from typing import Dict, List

logger = logging.getLogger(__name__)

RAW_FILES: Dict[str, str] = {
    "leads": "leads.csv",
    "activities": "activities.csv",
    "opportunities": "opportunities.csv",
    "orders": "orders.csv",
    "tickets": "tickets.csv",
}


def read_csv_rows(path: Path) -> List[Dict[str, str]]:
    """Read a UTF-8 CSV file into a list of raw string dictionaries."""
    if not path.exists():
        raise FileNotFoundError(f"Required raw extract missing: {path}")
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        return list(csv.DictReader(fh))


def extract_all(raw_dir: Path) -> Dict[str, List[Dict[str, str]]]:
    """Extract all five CRM CSV extracts and log input row counts."""
    extracted: Dict[str, List[Dict[str, str]]] = {}
    for table_name, filename in RAW_FILES.items():
        rows = read_csv_rows(raw_dir / filename)
        extracted[table_name] = rows
        logger.info("Extracted %-14s: %d rows", table_name, len(rows))
    return extracted
