"""Direct execution tests for sql/analytics.sql and agreement with src/verify.py."""

import csv
import re
import sqlite3
from datetime import date
from pathlib import Path

from src.pipeline import PROJECT_ROOT, run_pipeline
from src.verify import _print_report, verify_pipeline

AS_OF = date(2026, 11, 16)
ANALYTICS_SQL_PATH = PROJECT_ROOT / "sql" / "analytics.sql"


def _extract_sql_statements(sql_path: Path) -> list[str]:
    """Strip block/line comments and split sql/analytics.sql into executable statements."""
    text = sql_path.read_text(encoding="utf-8")
    no_block = re.sub(r"/\*.*?\*/", "", text, flags=re.DOTALL)
    lines = [ln for ln in no_block.splitlines() if not ln.strip().startswith("--")]
    cleaned = "\n".join(lines)
    return [stmt.strip() for stmt in cleaned.split(";") if stmt.strip()]


def _write_csv(path: Path, headers: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=headers)
        writer.writeheader()
        writer.writerows(rows)


def _build_synthetic_raw(raw_dir: Path, orders: list[dict], tickets: list[dict]) -> None:
    _write_csv(
        raw_dir / "leads.csv",
        [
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
        ],
        [
            {
                "lead_id": "L1",
                "first_name": "Alex",
                "last_name": "Buyer",
                "email": "alex@acme.example.com",
                "phone": "(555) 111-2222",
                "company": "Acme",
                "company_size": "200",
                "industry": "SaaS",
                "country": "USA",
                "source": "Website",
                "lead_status": "Converted",
                "created_date": "2026-01-10",
                "owner": "a.rao",
            }
        ],
    )
    _write_csv(
        raw_dir / "activities.csv", ["activity_id", "lead_id", "activity_type", "activity_date"], []
    )
    _write_csv(
        raw_dir / "opportunities.csv", ["opp_id", "lead_id", "stage", "amount", "close_date"], []
    )
    _write_csv(
        raw_dir / "orders.csv",
        ["order_id", "lead_id", "order_date", "amount", "contract_end_date"],
        orders,
    )
    _write_csv(
        raw_dir / "tickets.csv",
        ["ticket_id", "lead_id", "opened_date", "status", "severity"],
        tickets,
    )


def test_submitted_analytics_sql_matches_verifier_on_supplied_extracts(tmp_path):
    stmts = _extract_sql_statements(ANALYTICS_SQL_PATH)
    # Q1, Q2, Q3 summary, Q3 team breakdown, Q4, Q5, Stretch Q6 = 7 statements
    assert len(stmts) == 7

    out_dir = tmp_path / "output"
    db_path = out_dir / "warehouse.db"
    run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)

    report = verify_pipeline(as_of_date=AS_OF)

    conn = sqlite3.connect(db_path)
    try:
        q1_rows = conn.execute(stmts[0]).fetchall()
        q2_rows = conn.execute(stmts[1]).fetchall()
        q3_summary = conn.execute(stmts[2]).fetchone()
        q3_teams = conn.execute(stmts[3]).fetchall()
        q4_rows = conn.execute(stmts[4]).fetchall()
        q5_rows = conn.execute(stmts[5]).fetchall()
    finally:
        conn.close()

    assert q1_rows == [(r["lifecycle_stage"], r["lead_count"]) for r in report["q1_stages"]]
    assert q2_rows == [
        (r["queue_type"], r["assigned_team"], r["priority"], r["lead_count"])
        for r in report["q2_workload"]
    ]
    assert q3_summary == (12, 423000.0, 3, 125000.0, 29.55)
    assert q3_summary == (
        report["q3_renewal"]["customers"],
        report["q3_renewal"]["total_ltv"],
        report["q3_renewal"]["service_customers"],
        report["q3_renewal"]["service_ltv"],
        report["q3_renewal"]["service_pct"],
    )
    assert q3_teams == [("Renewals", 9, 298000.0), ("Service", 3, 125000.0)]
    assert q4_rows[0] == (1, "Paid Search", 23, 34, 67.65)
    assert len(q5_rows) == 7 and q5_rows[0][0] == "L0118" and q5_rows[0][3] == 120000.0


def test_q3_empty_renewal_window_single_renewal_and_duplicate_urgent_tickets(tmp_path, capsys):
    stmts = _extract_sql_statements(ANALYTICS_SQL_PATH)
    q3_summary_sql = stmts[2]

    # Scenario 1: No expiring contracts -> (0, 0.0, 0, 0.0, None) in SQL and N/A in CLI
    raw_empty = tmp_path / "raw_empty"
    _build_synthetic_raw(
        raw_empty,
        orders=[
            {
                "order_id": "O1",
                "lead_id": "L1",
                "order_date": "2026-06-01",
                "amount": "100",
                "contract_end_date": "2027-06-01",
            }
        ],
        tickets=[],
    )
    out_empty = tmp_path / "out_empty"
    run_pipeline(
        as_of_date=AS_OF,
        raw_dir=raw_empty,
        output_dir=out_empty,
        db_path=out_empty / "warehouse.db",
    )
    conn = sqlite3.connect(out_empty / "warehouse.db")
    assert conn.execute(q3_summary_sql).fetchone() == (0, 0.0, 0, 0.0, None)
    conn.close()

    rep_empty = verify_pipeline(as_of_date=AS_OF, raw_dir=raw_empty)
    assert rep_empty["q3_renewal"] == {
        "customers": 0,
        "total_ltv": 0.0,
        "service_customers": 0,
        "service_ltv": 0.0,
        "service_pct": None,
    }
    _print_report(rep_empty)
    captured = capsys.readouterr().out
    assert "N/A" in captured

    # Scenario 2: One renewal worth $100 with no urgent ticket -> (1, 100.0, 0, 0.0, 0.0)
    raw_clean = tmp_path / "raw_clean"
    _build_synthetic_raw(
        raw_clean,
        orders=[
            {
                "order_id": "O1",
                "lead_id": "L1",
                "order_date": "2025-12-01",
                "amount": "100",
                "contract_end_date": "2026-12-01",
            }
        ],
        tickets=[],
    )
    out_clean = tmp_path / "out_clean"
    run_pipeline(
        as_of_date=AS_OF,
        raw_dir=raw_clean,
        output_dir=out_clean,
        db_path=out_clean / "warehouse.db",
    )
    conn = sqlite3.connect(out_clean / "warehouse.db")
    assert conn.execute(q3_summary_sql).fetchone() == (1, 100.0, 0, 0.0, 0.0)
    conn.close()

    # Scenario 3: One renewal worth $100 with TWO urgent tickets -> LTV counted once (1, 100.0, 1, 100.0, 100.0)
    raw_dup_tkt = tmp_path / "raw_dup_tkt"
    _build_synthetic_raw(
        raw_dup_tkt,
        orders=[
            {
                "order_id": "O1",
                "lead_id": "L1",
                "order_date": "2025-12-01",
                "amount": "100",
                "contract_end_date": "2026-12-01",
            }
        ],
        tickets=[
            {
                "ticket_id": "T1",
                "lead_id": "L1",
                "opened_date": "2026-11-10",
                "status": "Escalated",
                "severity": "High",
            },
            {
                "ticket_id": "T2",
                "lead_id": "L1",
                "opened_date": "2026-11-12",
                "status": "Open",
                "severity": "High",
            },
        ],
    )
    out_dup = tmp_path / "out_dup"
    run_pipeline(
        as_of_date=AS_OF, raw_dir=raw_dup_tkt, output_dir=out_dup, db_path=out_dup / "warehouse.db"
    )
    conn = sqlite3.connect(out_dup / "warehouse.db")
    assert conn.execute(q3_summary_sql).fetchone() == (1, 100.0, 1, 100.0, 100.0)
    conn.close()
