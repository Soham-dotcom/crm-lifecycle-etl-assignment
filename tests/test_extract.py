"""Regression tests for CSV header validation and zero-lead batch protection (Fix A)."""

import shutil
from datetime import date
from pathlib import Path

import pytest

from src.extract import (
    RAW_FILES,
    EmptyLeadsBatchError,
    HeaderValidationError,
    extract_all,
)
from src.pipeline import PROJECT_ROOT, run_pipeline

AS_OF = date(2026, 11, 16)
RAW_SRC = PROJECT_ROOT / "data" / "raw"


def _copy_raw(dst: Path) -> Path:
    dst.mkdir(parents=True, exist_ok=True)
    for fname in RAW_FILES.values():
        shutil.copy2(RAW_SRC / fname, dst / fname)
    return dst


def test_missing_file_fails(tmp_path):
    raw_dir = _copy_raw(tmp_path / "raw")
    (raw_dir / "orders.csv").unlink()
    with pytest.raises(FileNotFoundError, match="orders.csv"):
        extract_all(raw_dir)


def test_empty_file_fails(tmp_path):
    raw_dir = _copy_raw(tmp_path / "raw")
    (raw_dir / "orders.csv").write_text("", encoding="utf-8")
    with pytest.raises(HeaderValidationError, match="orders.csv"):
        extract_all(raw_dir)


def test_renamed_orders_amount_header_fails_and_preserves_last_good_outputs(tmp_path):
    raw_dir = _copy_raw(tmp_path / "raw")
    out_dir = tmp_path / "output"
    db_path = out_dir / "warehouse.db"

    # First publish a valid baseline run
    run_pipeline(as_of_date=AS_OF, raw_dir=raw_dir, output_dir=out_dir, db_path=db_path)
    before_queues = {p.name: p.read_bytes() for p in sorted((out_dir / "queues").glob("*.csv"))}
    before_db = db_path.read_bytes()

    # Rename orders.amount -> total_amount
    orders_path = raw_dir / "orders.csv"
    text = orders_path.read_text(encoding="utf-8")
    orders_path.write_text(text.replace("amount", "total_amount", 1), encoding="utf-8")

    with pytest.raises(HeaderValidationError) as exc_info:
        run_pipeline(as_of_date=AS_OF, raw_dir=raw_dir, output_dir=out_dir, db_path=db_path)
    assert "orders.csv" in str(exc_info.value)
    assert "amount" in str(exc_info.value)

    # Last successful outputs survive untouched
    after_queues = {p.name: p.read_bytes() for p in sorted((out_dir / "queues").glob("*.csv"))}
    assert after_queues == before_queues
    assert db_path.read_bytes() == before_db


def test_duplicate_and_blank_headers_fail(tmp_path):
    raw_dir = _copy_raw(tmp_path / "raw")
    tickets_path = raw_dir / "tickets.csv"
    tickets_path.write_text(
        "ticket_id,lead_id,opened_date,status,severity,status\n", encoding="utf-8"
    )
    with pytest.raises(HeaderValidationError, match="duplicate header"):
        extract_all(raw_dir)

    tickets_path.write_text("ticket_id,lead_id,opened_date,status,severity,\n", encoding="utf-8")
    with pytest.raises(HeaderValidationError, match="blank header"):
        extract_all(raw_dir)


def test_reordered_headers_bom_and_extra_column_succeed(tmp_path):
    raw_dir = _copy_raw(tmp_path / "raw")
    # Rewrite tickets.csv with UTF-8 BOM, reversed column order, and an extra column
    tickets_path = raw_dir / "tickets.csv"
    tickets_path.write_text(
        "\ufeffseverity,status,opened_date,lead_id,ticket_id,extra_note\n"
        "High,Open,2026-11-10,L0001,T99999,vip\n",
        encoding="utf-8",
    )
    data = extract_all(raw_dir)
    assert len(data["tickets"]) == 1
    assert data["tickets"][0]["ticket_id"] == "T99999"
    assert data["tickets"][0]["extra_note"] == "vip"


def test_zero_lead_batch_rejected_but_empty_child_table_allowed(tmp_path):
    raw_dir = _copy_raw(tmp_path / "raw")
    # Header-only child table is allowed
    (raw_dir / "tickets.csv").write_text(
        "ticket_id,lead_id,opened_date,status,severity\n", encoding="utf-8"
    )
    data = extract_all(raw_dir)
    assert data["tickets"] == []

    # Header-only leads.csv is rejected as a safety check
    (raw_dir / "leads.csv").write_text(
        "lead_id,first_name,last_name,email,phone,company,company_size,industry,country,source,lead_status,created_date,owner\n",
        encoding="utf-8",
    )
    with pytest.raises(EmptyLeadsBatchError, match="zero data rows"):
        extract_all(raw_dir)
