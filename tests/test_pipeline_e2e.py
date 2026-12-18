"""End-to-end pipeline, idempotency, fixture, and rule-change tests."""

from dataclasses import replace
from datetime import date
from pathlib import Path
import sqlite3

import pytest
import yaml

from src.config import load_rules
from src.dedupe import (
    clean_and_dedupe_leads,
    clean_and_remap_activities,
    clean_and_remap_opportunities,
    clean_and_remap_orders,
    clean_and_remap_tickets,
)
from src.extract import extract_all
from src.load import SnapshotConflictError
from src.pipeline import PROJECT_ROOT, run_pipeline
from src.routing import TEAM_FILENAMES, TEAM_SERVICE, route_leads
from src.scoring import compute_lead_scores

AS_OF = date(2026, 11, 16)


def test_e2e_reconciliation_idempotency_and_fixtures(tmp_path):
    out_dir = tmp_path / "output"
    db_path = out_dir / "warehouse.db"

    summary_1 = run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)
    assert summary_1["snapshot_status"] == "published"
    assert summary_1["tables"]["leads"] == {"input": 259, "accepted": 240, "merged": 10, "rejected": 9}
    assert summary_1["tables"]["activities"] == {"input": 963, "accepted": 942, "merged": 0, "rejected": 21}
    assert summary_1["tables"]["opportunities"] == {"input": 99, "accepted": 99, "merged": 0, "rejected": 0}
    assert summary_1["tables"]["orders"] == {"input": 68, "accepted": 66, "merged": 0, "rejected": 2}
    assert summary_1["tables"]["tickets"] == {"input": 82, "accepted": 81, "merged": 0, "rejected": 1}
    assert summary_1["total_rejects"] == 33
    assert summary_1["routed_leads"] == 240

    # Capture exported file contents after Run 1
    files_run1 = {
        p.name: p.read_bytes()
        for p in sorted((out_dir / "queues").glob("*.csv")) + [out_dir / "rejects.csv"]
    }
    assert len(files_run1) == len(TEAM_FILENAMES) + 1

    # Run 2 with identical inputs and date -> must be strictly idempotent
    summary_2 = run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)
    assert summary_2["snapshot_status"] == "replayed_noop"

    files_run2 = {
        p.name: p.read_bytes()
        for p in sorted((out_dir / "queues").glob("*.csv")) + [out_dir / "rejects.csv"]
    }
    assert files_run1 == files_run2

    conn = sqlite3.connect(db_path)
    try:
        # Exactly 240 rows in lead_routing and 240 in snapshot for 2026-11-16 (no duplicates)
        assert conn.execute("SELECT COUNT(*) FROM lead_routing").fetchone()[0] == 240
        assert conn.execute("SELECT COUNT(*) FROM fact_lead_lifecycle_snapshots WHERE as_of_date='2026-11-16'").fetchone()[0] == 240

        # Renewal window LTV check: 12 customers, $423,000
        cnt, ltv = conn.execute("SELECT COUNT(*), SUM(lifetime_value) FROM lead_routing WHERE in_renewal_window = 1").fetchone()
        assert cnt == 12 and ltv == 423000.0

        # Required dataset fixture checks
        for lid in ("L0008", "L0010", "L0084", "L0090"):
            stage = conn.execute("SELECT lifecycle_stage FROM lead_routing WHERE lead_id = ?", (lid,)).fetchone()[0]
            assert stage == "Subscriber", f"Expected {lid} to be Subscriber, got {stage}"

        for lid in ("L0123", "L0139", "L0175"):
            team, in_rw = conn.execute(
                "SELECT assigned_team, in_renewal_window FROM lead_routing WHERE lead_id = ?", (lid,)
            ).fetchone()
            assert team == TEAM_SERVICE and in_rw == 1
    finally:
        conn.close()


def test_rule_change_60_to_70_moves_14_leads_and_preserves_history(tmp_path):
    raw = extract_all(PROJECT_ROOT / "data" / "raw")
    leads, id_map, _, _, _ = clean_and_dedupe_leads(raw["leads"], AS_OF)
    valid_ids = {r["lead_id"] for r in leads}
    acts, _, _ = clean_and_remap_activities(raw["activities"], valid_ids, id_map, AS_OF)
    opps, _, _ = clean_and_remap_opportunities(raw["opportunities"], valid_ids, id_map)
    orders, _, _ = clean_and_remap_orders(raw["orders"], valid_ids, id_map, AS_OF)
    tickets, _, _ = clean_and_remap_tickets(raw["tickets"], valid_ids, id_map, AS_OF)

    rules_60 = load_rules(PROJECT_ROOT / "config" / "rules.yaml")
    rules_70 = replace(
        rules_60,
        rule_version="1.1.0",
        thresholds=replace(rules_60.thresholds, sql_score=70.0),
    )

    scores = compute_lead_scores(acts, AS_OF, rules_60.scoring)
    dec_60 = {d["lead_id"]: d for d in route_leads(leads, acts, opps, orders, tickets, scores, AS_OF, rules_60)}
    dec_70 = {d["lead_id"]: d for d in route_leads(leads, acts, opps, orders, tickets, scores, AS_OF, rules_70)}

    moved_sql_to_mql = [
        lid
        for lid in dec_60
        if dec_60[lid]["lifecycle_stage"] == "Sales-qualified lead (SQL)"
        and dec_70[lid]["lifecycle_stage"] == "Marketing-qualified lead (MQL)"
    ]
    assert len(moved_sql_to_mql) == 14

    # Verify snapshot immutability: conflicting replay on 2026-11-16 is rejected,
    # while publishing on 2026-11-17 succeeds without altering 2026-11-16 history.
    out_dir = tmp_path / "output"
    db_path = out_dir / "warehouse.db"
    run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)

    cfg_v11 = tmp_path / "rules_v1_1.yaml"
    raw_cfg = yaml.safe_load((PROJECT_ROOT / "config" / "rules.yaml").read_text(encoding="utf-8"))
    raw_cfg["rule_version"] = "1.1.0"
    raw_cfg["effective_date"] = "2026-11-17"
    raw_cfg["thresholds"]["sql_score"] = 70
    cfg_v11.write_text(yaml.safe_dump(raw_cfg), encoding="utf-8")

    with pytest.raises(SnapshotConflictError):
        run_pipeline(as_of_date=AS_OF, config_path=cfg_v11, output_dir=out_dir, db_path=db_path)

    # Next day run with v1.1.0 succeeds and leaves 2026-11-16 untouched
    summary_next = run_pipeline(as_of_date=date(2026, 11, 17), config_path=cfg_v11, output_dir=out_dir, db_path=db_path)
    assert summary_next["snapshot_status"] == "published"

    conn = sqlite3.connect(db_path)
    try:
        sql_nov16 = conn.execute(
            "SELECT COUNT(*) FROM fact_lead_lifecycle_snapshots WHERE as_of_date='2026-11-16' AND lifecycle_stage='Sales-qualified lead (SQL)'"
        ).fetchone()[0]
        assert sql_nov16 == 53
    finally:
        conn.close()
