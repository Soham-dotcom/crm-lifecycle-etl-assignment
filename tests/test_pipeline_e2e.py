"""End-to-end pipeline, idempotency, effective-date, replay, publication failure, and verifier tests."""

import csv
import json
import os
import sqlite3
from collections import Counter
from dataclasses import replace
from datetime import date
from pathlib import Path

import pytest
import yaml

import src.load as load_mod
from src.config import RuleEffectiveDateError, load_rules
from src.dedupe import (
    clean_and_dedupe_leads,
    clean_and_remap_activities,
    clean_and_remap_opportunities,
    clean_and_remap_orders,
    clean_and_remap_tickets,
)
from src.extract import RAW_FILES, EmptyLeadsBatchError, extract_all
from src.load import (
    LOCK_FILENAME,
    MANIFEST_FILENAME,
    ConcurrentWriterError,
    HistoricalReplayError,
    SnapshotConflictError,
)
from src.pipeline import PROJECT_ROOT, run_pipeline
from src.routing import TEAM_FILENAMES, TEAM_SERVICE, route_leads
from src.scoring import compute_lead_score_details
from src.verify import verify_pipeline

AS_OF = date(2026, 11, 16)
NEXT_DAY = date(2026, 11, 17)


def _write_rules(tmp_path: Path, name: str, **updates) -> Path:
    raw = yaml.safe_load((PROJECT_ROOT / "config" / "rules.yaml").read_text(encoding="utf-8"))
    for key, val in updates.items():
        if key == "sql_score":
            raw["thresholds"]["sql_score"] = val
        else:
            raw[key] = val
    path = tmp_path / name
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    return path


def _read_all_csv_bytes(out_dir: Path) -> dict[str, bytes]:
    files = sorted((out_dir / "queues").glob("*.csv")) + [out_dir / "rejects.csv"]
    return {p.relative_to(out_dir).as_posix(): p.read_bytes() for p in files}


def test_e2e_reconciliation_idempotency_fixtures_and_due_dates(tmp_path):
    out_dir = tmp_path / "output"
    db_path = out_dir / "warehouse.db"

    summary_1 = run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)
    assert summary_1["snapshot_status"] == "published"
    assert summary_1["tables"]["leads"] == {
        "input": 259,
        "accepted": 240,
        "merged": 10,
        "rejected": 9,
    }
    assert summary_1["tables"]["activities"] == {
        "input": 963,
        "accepted": 942,
        "merged": 0,
        "rejected": 21,
    }
    assert summary_1["tables"]["opportunities"] == {
        "input": 99,
        "accepted": 99,
        "merged": 0,
        "rejected": 0,
    }
    assert summary_1["tables"]["orders"] == {
        "input": 68,
        "accepted": 66,
        "merged": 0,
        "rejected": 2,
    }
    assert summary_1["tables"]["tickets"] == {
        "input": 82,
        "accepted": 81,
        "merged": 0,
        "rejected": 1,
    }
    assert summary_1["total_rejects"] == 33
    assert summary_1["routed_leads"] == 240

    files_run1 = _read_all_csv_bytes(out_dir)
    assert len(files_run1) == len(TEAM_FILENAMES) + 1

    # Idempotent second run
    summary_2 = run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)
    assert summary_2["snapshot_status"] == "replayed_noop"
    assert _read_all_csv_bytes(out_dir) == files_run1

    # Check due-date distribution and L0008 / L0139 enrichment in queue CSVs
    due_counts = Counter()
    rows_by_id = {}
    for fname in TEAM_FILENAMES.values():
        with (out_dir / "queues" / fname).open("r", encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                due_counts[row["action_due_date"]] += 1
                rows_by_id[row["lead_id"]] = row

    assert due_counts == {
        "2026-11-16": 12,
        "2026-11-17": 110,
        "2026-11-19": 20,
        "2026-11-23": 87,
        "": 11,
    }
    assert rows_by_id["L0008"]["score_breakdown"] == "web_visit:3"
    assert rows_by_id["L0139"]["assigned_team"] == TEAM_SERVICE
    assert rows_by_id["L0139"]["action_due_date"] == "2026-11-16"
    assert "T00053" in rows_by_id["L0139"]["recommended_action"]

    conn = sqlite3.connect(db_path)
    try:
        cnt, ltv = conn.execute(
            "SELECT COUNT(*), SUM(lifetime_value) FROM lead_routing WHERE in_renewal_window = 1"
        ).fetchone()
        assert cnt == 12 and ltv == 423000.0

        # Service-held renewal-window LTV share = 3 customers, $125,000 / $423,000 = 29.55%
        svc_cnt, svc_ltv, pct = conn.execute(
            """
            SELECT SUM(CASE WHEN assigned_team = 'Service' THEN 1 ELSE 0 END),
                   SUM(CASE WHEN assigned_team = 'Service' THEN lifetime_value ELSE 0.0 END),
                   ROUND(100.0 * SUM(CASE WHEN assigned_team = 'Service' THEN lifetime_value ELSE 0.0 END) / NULLIF(SUM(lifetime_value), 0.0), 2)
            FROM lead_routing WHERE in_renewal_window = 1
            """
        ).fetchone()
        assert svc_cnt == 3 and svc_ltv == 125000.0 and pct == 29.55

        for lid in ("L0008", "L0010", "L0084", "L0090"):
            assert (
                conn.execute(
                    "SELECT lifecycle_stage FROM lead_routing WHERE lead_id = ?", (lid,)
                ).fetchone()[0]
                == "Subscriber"
            )

        for lid in ("L0123", "L0139", "L0175"):
            team, in_rw = conn.execute(
                "SELECT assigned_team, in_renewal_window FROM lead_routing WHERE lead_id = ?",
                (lid,),
            ).fetchone()
            assert team == TEAM_SERVICE and in_rw == 1
    finally:
        conn.close()


def test_fix_b_future_effective_date_rejected_on_fresh_and_existing_warehouse(tmp_path):
    cfg_future = _write_rules(
        tmp_path,
        "rules_future.yaml",
        rule_version="1.1.0",
        effective_date="2026-11-17",
        sql_score=70,
    )
    out_dir = tmp_path / "output"
    db_path = out_dir / "warehouse.db"

    # Fresh warehouse: future rule must fail before creating outputs
    with pytest.raises(RuleEffectiveDateError) as exc_fresh:
        run_pipeline(as_of_date=AS_OF, config_path=cfg_future, output_dir=out_dir, db_path=db_path)
    assert (
        "1.1.0" in str(exc_fresh.value)
        and "2026-11-17" in str(exc_fresh.value)
        and "2026-11-16" in str(exc_fresh.value)
    )
    assert not db_path.exists()

    # Existing warehouse: future rule must also fail without altering published data
    run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)
    with pytest.raises(RuleEffectiveDateError):
        run_pipeline(as_of_date=AS_OF, config_path=cfg_future, output_dir=out_dir, db_path=db_path)


def test_fix_b_snapshot_conflict_and_in_memory_60_to_70_and_nov17_publish(tmp_path):
    # 1. Fixed-date 60 -> 70 comparison in memory moves exactly 14 leads SQL -> MQL
    raw = extract_all(PROJECT_ROOT / "data" / "raw")
    leads, id_map, _, _, _ = clean_and_dedupe_leads(raw["leads"], AS_OF)
    valid_ids = {r["lead_id"] for r in leads}
    acts, _, _ = clean_and_remap_activities(raw["activities"], valid_ids, id_map, AS_OF)
    opps, _, _ = clean_and_remap_opportunities(raw["opportunities"], valid_ids, id_map)
    orders, _, _ = clean_and_remap_orders(raw["orders"], valid_ids, id_map, AS_OF)
    tickets, _, _ = clean_and_remap_tickets(raw["tickets"], valid_ids, id_map, AS_OF)

    rules_60 = load_rules(PROJECT_ROOT / "config" / "rules.yaml")
    rules_70 = replace(
        rules_60, rule_version="1.1.0", thresholds=replace(rules_60.thresholds, sql_score=70.0)
    )
    scores, breakdowns = compute_lead_score_details(acts, AS_OF, rules_60.scoring)
    dec_60 = {
        d["lead_id"]: d
        for d in route_leads(
            leads, acts, opps, orders, tickets, scores, AS_OF, rules_60, breakdowns
        )
    }
    dec_70 = {
        d["lead_id"]: d
        for d in route_leads(
            leads, acts, opps, orders, tickets, scores, AS_OF, rules_70, breakdowns
        )
    }
    moved = [
        lid
        for lid in dec_60
        if dec_60[lid]["lifecycle_stage"] == "Sales-qualified lead (SQL)"
        and dec_70[lid]["lifecycle_stage"] == "Marketing-qualified lead (MQL)"
    ]
    assert len(moved) == 14

    # 2. SnapshotConflictError tested separately using an eligible rule version (effective_date == 2026-11-16)
    out_dir = tmp_path / "output"
    db_path = out_dir / "warehouse.db"
    run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)

    conn = sqlite3.connect(db_path)
    nov16_before = conn.execute(
        "SELECT * FROM fact_lead_lifecycle_snapshots WHERE as_of_date='2026-11-16' ORDER BY lead_id"
    ).fetchall()
    conn.close()

    cfg_conflict = _write_rules(
        tmp_path,
        "rules_conflict.yaml",
        rule_version="1.0.1",
        effective_date="2026-11-16",
        sql_score=70,
    )
    with pytest.raises(SnapshotConflictError):
        run_pipeline(
            as_of_date=AS_OF, config_path=cfg_conflict, output_dir=out_dir, db_path=db_path
        )

    # 3. Publish v1.1.0 on Nov 17 -> every Nov 16 snapshot field stays identical
    cfg_nov17 = _write_rules(
        tmp_path, "rules_v11.yaml", rule_version="1.1.0", effective_date="2026-11-17", sql_score=70
    )
    res_nov17 = run_pipeline(
        as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path
    )
    assert res_nov17["snapshot_status"] == "published"

    conn = sqlite3.connect(db_path)
    nov16_after = conn.execute(
        "SELECT * FROM fact_lead_lifecycle_snapshots WHERE as_of_date='2026-11-16' ORDER BY lead_id"
    ).fetchall()
    conn.close()
    assert nov16_after == nov16_before


def test_fix_c_historical_replays_protect_live_queues(tmp_path):
    out_dir = tmp_path / "output"
    db_path = out_dir / "warehouse.db"
    cfg_nov17 = _write_rules(
        tmp_path, "rules_v11.yaml", rule_version="1.1.0", effective_date="2026-11-17", sql_score=70
    )

    # Run Nov 16 -> Nov 17
    run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)
    run_pipeline(as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path)
    nov17_csvs = _read_all_csv_bytes(out_dir)

    # Replay Nov 16 after Nov 17 -> read-only no-op; live queues and lead_routing stay on Nov 17
    res_replay = run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)
    assert res_replay["snapshot_status"] == "historical_replay_noop"
    assert res_replay["live_updated"] is False
    assert _read_all_csv_bytes(out_dir) == nov17_csvs

    conn = sqlite3.connect(db_path)
    try:
        assert conn.execute("SELECT DISTINCT as_of_date FROM lead_routing").fetchall() == [
            ("2026-11-17",)
        ]
        assert (
            conn.execute(
                "SELECT COUNT(DISTINCT as_of_date) FROM fact_lead_lifecycle_snapshots"
            ).fetchone()[0]
            == 2
        )
    finally:
        conn.close()

    # Same-day retry on latest date (Nov 17) regenerates a missing queue file
    renewals_csv = out_dir / "queues" / "renewals.csv"
    renewals_csv.unlink()
    res_retry = run_pipeline(
        as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path
    )
    assert res_retry["snapshot_status"] == "replayed_noop"
    assert renewals_csv.exists()
    assert _read_all_csv_bytes(out_dir) == nov17_csvs

    # Older unpublished date (Nov 15) rejected in live destination, allowed in fresh destination
    cfg_nov15 = _write_rules(
        tmp_path, "rules_nov15.yaml", rule_version="1.0.0", effective_date="2026-11-01"
    )
    with pytest.raises(HistoricalReplayError):
        run_pipeline(
            as_of_date=date(2026, 11, 15),
            config_path=cfg_nov15,
            output_dir=out_dir,
            db_path=db_path,
        )

    fresh_out = tmp_path / "historical_nov15"
    res_fresh = run_pipeline(
        as_of_date=date(2026, 11, 15),
        config_path=cfg_nov15,
        output_dir=fresh_out,
        db_path=fresh_out / "warehouse.db",
    )
    assert res_fresh["snapshot_status"] == "published"


def test_fix_d_failure_injection_rollback_lock_and_restart_recovery(tmp_path, monkeypatch):
    out_dir = tmp_path / "output"
    db_path = out_dir / "warehouse.db"

    # 1. First-run failure on 2nd CSV replacement leaves zero live files and no false SUCCESS
    real_replace = os.replace
    calls = {"n": 0}

    def fail_on_second(src, dst):
        calls["n"] += 1
        if calls["n"] == 2:
            raise OSError("Simulated disk error on 2nd CSV replace")
        real_replace(src, dst)

    monkeypatch.setattr(load_mod, "_replace_file", fail_on_second)
    with pytest.raises(OSError, match="2nd CSV replace"):
        run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)

    assert not (out_dir / "rejects.csv").exists()
    assert list((out_dir / "queues").glob("*.csv")) == []
    conn = sqlite3.connect(db_path)
    assert conn.execute("SELECT COUNT(*) FROM etl_runs").fetchone()[0] == 0
    conn.close()

    # 2. Clean baseline run succeeds on retry
    monkeypatch.setattr(load_mod, "_replace_file", real_replace)
    run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)
    nov16_csvs = _read_all_csv_bytes(out_dir)

    # 3. Failure on last CSV replacement (11th) during Nov 17 run rolls back all 10 earlier CSVs & DB
    cfg_nov17 = _write_rules(
        tmp_path, "rules_v11.yaml", rule_version="1.1.0", effective_date="2026-11-17", sql_score=70
    )
    calls["n"] = 0

    def fail_on_last(src, dst):
        calls["n"] += 1
        if calls["n"] == 11:
            raise OSError("Simulated error on last CSV replace")
        real_replace(src, dst)

    monkeypatch.setattr(load_mod, "_replace_file", fail_on_last)
    with pytest.raises(OSError, match="last CSV replace"):
        run_pipeline(
            as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path
        )

    assert _read_all_csv_bytes(out_dir) == nov16_csvs
    conn = sqlite3.connect(db_path)
    assert conn.execute("SELECT DISTINCT as_of_date FROM lead_routing").fetchall() == [
        ("2026-11-16",)
    ]
    conn.close()

    # 4. Failure on DB commit restores all 11 CSVs and rolls back DB
    monkeypatch.setattr(load_mod, "_replace_file", real_replace)

    def fail_commit(conn_obj):
        raise sqlite3.OperationalError("Simulated commit failure")

    monkeypatch.setattr(load_mod, "_commit_connection", fail_commit)
    with pytest.raises(sqlite3.OperationalError, match="commit failure"):
        run_pipeline(
            as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path
        )

    assert _read_all_csv_bytes(out_dir) == nov16_csvs
    monkeypatch.setattr(load_mod, "_commit_connection", lambda c: c.commit())

    # 5. Leftover .etl.lock file with no live writer does NOT block retries
    lock_file = out_dir / LOCK_FILENAME
    lock_file.write_text('{"pid": 99999}', encoding="utf-8")

    # 6. Restart recovery from an unfinished uncommitted manifest restores overwritten file before retrying
    backup_dir = out_dir / ".backup_crashed"
    (backup_dir / "queues").mkdir(parents=True, exist_ok=True)
    svc_live = out_dir / "queues" / "service.csv"
    (backup_dir / "queues" / "service.csv").write_bytes(svc_live.read_bytes())
    svc_live.write_text("CORRUPTED_PARTIAL_WRITE", encoding="utf-8")
    (out_dir / ".staging_crashed").mkdir(parents=True, exist_ok=True)
    manifest = {
        "run_id": "uncommitted_run_xyz",
        "as_of_date": "2026-11-17",
        "output_dir": str(out_dir.resolve()),
        "db_path": str(db_path.resolve()),
        "staging_dir": str(out_dir / ".staging_crashed"),
        "backup_dir": str(backup_dir),
        "targets": [
            {"live_path": str(svc_live), "backup_rel": "queues/service.csv", "was_absent": False}
        ],
    }
    (out_dir / MANIFEST_FILENAME).write_text(json.dumps(manifest), encoding="utf-8")

    # Recovery runs automatically on restart even with leftover .etl.lock, then Nov 17 publishes cleanly
    res_recovered = run_pipeline(
        as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path
    )
    assert res_recovered["recovery_state"] == "rolled_back_uncommitted"
    assert res_recovered["snapshot_status"] == "published"
    assert not (out_dir / MANIFEST_FILENAME).exists()

    # Verify recovered Nov 17 outputs match a clean Nov 17 run
    clean_out = tmp_path / "clean_nov17"
    run_pipeline(
        as_of_date=NEXT_DAY,
        config_path=cfg_nov17,
        output_dir=clean_out,
        db_path=clean_out / "warehouse.db",
    )
    assert _read_all_csv_bytes(out_dir) == _read_all_csv_bytes(clean_out)


def test_abrupt_process_kill_recovers_and_live_lock_blocks_competing_writer(tmp_path):
    import subprocess
    import sys

    out_dir = tmp_path / "output"
    db_path = out_dir / "warehouse.db"
    cfg_nov17 = _write_rules(
        tmp_path, "rules_v11.yaml", rule_version="1.1.0", effective_date="2026-11-17", sql_score=70
    )

    # Publish Nov 16 baseline
    run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)
    conn = sqlite3.connect(db_path)
    nov16_snaps_before = conn.execute(
        "SELECT * FROM fact_lead_lifecycle_snapshots WHERE as_of_date='2026-11-16' ORDER BY lead_id"
    ).fetchall()
    conn.close()

    # 1. Spawn a real child process for Nov 17 that signals right after 1st CSV replacement, then kill it abruptly
    child_code = (
        "import os, time, sys\n"
        "from datetime import date\n"
        "from pathlib import Path\n"
        "import src.load as load_mod\n"
        "from src.pipeline import run_pipeline\n"
        "real_replace = os.replace\n"
        "count = {'n': 0}\n"
        "def hook(src, dst):\n"
        "    real_replace(src, dst)\n"
        "    count['n'] += 1\n"
        "    if count['n'] == 1:\n"
        "        print('REPLACED_ONE', flush=True)\n"
        "        time.sleep(30)\n"
        "load_mod._replace_file = hook\n"
        f"run_pipeline(as_of_date=date(2026, 11, 17), config_path=Path({str(cfg_nov17)!r}), "
        f"output_dir=Path({str(out_dir)!r}), db_path=Path({str(db_path)!r}))\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", child_code],
        cwd=str(PROJECT_ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        line = proc.stdout.readline().strip()
        assert line == "REPLACED_ONE", (
            f"Unexpected child output: {line!r} stderr={proc.stderr.read()!r}"
        )
        proc.kill()
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)

    # Interrupted run left lock + manifest behind and has NO SUCCESS row for 2026-11-17
    assert (out_dir / LOCK_FILENAME).exists()
    assert (out_dir / MANIFEST_FILENAME).exists()
    conn = sqlite3.connect(db_path)
    assert (
        conn.execute("SELECT COUNT(*) FROM etl_runs WHERE as_of_date='2026-11-17'").fetchone()[0]
        == 0
    )
    conn.close()

    # Retry WITHOUT manually removing .etl.lock -> recovers and publishes cleanly
    res_retry = run_pipeline(
        as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path
    )
    assert res_retry["recovery_state"] == "rolled_back_uncommitted"
    assert res_retry["snapshot_status"] == "published"

    clean_out = tmp_path / "clean_nov17"
    run_pipeline(
        as_of_date=NEXT_DAY,
        config_path=cfg_nov17,
        output_dir=clean_out,
        db_path=clean_out / "warehouse.db",
    )
    assert _read_all_csv_bytes(out_dir) == _read_all_csv_bytes(clean_out)

    # Nov 16 snapshots survive and next Nov 17 rerun is repeatable
    conn = sqlite3.connect(db_path)
    nov16_snaps_after = conn.execute(
        "SELECT * FROM fact_lead_lifecycle_snapshots WHERE as_of_date='2026-11-16' ORDER BY lead_id"
    ).fetchall()
    conn.close()
    assert nov16_snaps_after == nov16_snaps_before
    res_repeat = run_pipeline(
        as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path
    )
    assert res_repeat["snapshot_status"] == "replayed_noop"

    # 2. Genuine live lock held by another process blocks competing writer without modifying outputs
    nov17_csvs = _read_all_csv_bytes(out_dir)
    holder_code = (
        "import time\n"
        "from pathlib import Path\n"
        "from src.load import destination_lock\n"
        f"with destination_lock(Path({str(out_dir)!r})):\n"
        "    print('LOCK_HELD', flush=True)\n"
        "    time.sleep(30)\n"
    )
    holder = subprocess.Popen(
        [sys.executable, "-c", holder_code],
        cwd=str(PROJECT_ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout.readline().strip() == "LOCK_HELD"
        with pytest.raises(ConcurrentWriterError):
            run_pipeline(
                as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path
            )
        assert _read_all_csv_bytes(out_dir) == nov17_csvs
    finally:
        holder.kill()
        holder.wait(timeout=10)


def test_post_commit_cleanup_failure_keeps_committed_outputs_and_resumes(tmp_path, monkeypatch):
    out_dir = tmp_path / "output"
    db_path = out_dir / "warehouse.db"
    cfg_nov17 = _write_rules(
        tmp_path, "rules_v11.yaml", rule_version="1.1.0", effective_date="2026-11-17", sql_score=70
    )

    # Publish Nov 16 baseline
    run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)

    # Inject a cleanup error partway through cleanup (staging succeeds, backup fails) AFTER Nov 17 commits
    real_remove = load_mod._remove_path
    calls = {"n": 0}

    def fail_second_cleanup(path):
        calls["n"] += 1
        if calls["n"] == 2:
            raise OSError("Simulated transient cleanup error after commit")
        real_remove(path)

    monkeypatch.setattr(load_mod, "_remove_path", fail_second_cleanup)
    res_nov17 = run_pipeline(
        as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path
    )

    # Committed Nov 17 run MUST succeed with warning and MUST NOT roll back CSVs to Nov 16
    assert res_nov17["snapshot_status"] == "published"
    assert res_nov17["cleanup_warning"] is not None
    assert (out_dir / MANIFEST_FILENAME).exists()

    clean_out = tmp_path / "clean_nov17"
    monkeypatch.setattr(load_mod, "_remove_path", real_remove)
    run_pipeline(
        as_of_date=NEXT_DAY,
        config_path=cfg_nov17,
        output_dir=clean_out,
        db_path=clean_out / "warehouse.db",
    )
    assert _read_all_csv_bytes(out_dir) == _read_all_csv_bytes(clean_out)

    # Next invocation resumes cleanup for the committed manifest without touching outputs
    res_resume = run_pipeline(
        as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path
    )
    assert res_resume["recovery_state"] == "cleaned_committed"
    assert res_resume["snapshot_status"] == "replayed_noop"
    assert not (out_dir / MANIFEST_FILENAME).exists()

    # Ambiguous destination manifest and unverifiable commit state both block safely and preserve manifest
    (out_dir / MANIFEST_FILENAME).write_text(
        json.dumps(
            {
                "run_id": "ambiguous_run",
                "as_of_date": "2026-11-17",
                "output_dir": str(out_dir.resolve()),
                "db_path": str((tmp_path / "other.db").resolve()),
                "staging_dir": str(out_dir / ".staging_amb"),
                "backup_dir": str(out_dir / ".backup_amb"),
                "targets": [],
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(load_mod.PublicationError, match="Ambiguous recovery manifest"):
        run_pipeline(
            as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path
        )
    assert (out_dir / MANIFEST_FILENAME).exists()

    # Unverifiable commit state blocks writes and preserves manifest
    (out_dir / MANIFEST_FILENAME).write_text(
        json.dumps(
            {
                "run_id": "unverifiable_run",
                "as_of_date": "2026-11-17",
                "output_dir": str(out_dir.resolve()),
                "db_path": str(db_path.resolve()),
                "staging_dir": str(out_dir / ".staging_unv"),
                "backup_dir": str(out_dir / ".backup_unv"),
                "targets": [],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(load_mod, "_verify_run_commit_state", lambda _db, _rid: "unverifiable")
    with pytest.raises(load_mod.PublicationError, match="unverifiable_run"):
        run_pipeline(
            as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=db_path
        )
    assert (out_dir / MANIFEST_FILENAME).exists()


def test_verify_cli_module_passes_on_supplied_dataset():
    report = verify_pipeline(as_of_date=AS_OF)
    assert report["actionable_leads"] == 229
    assert report["suppressed_leads"] == 11
    assert report["q3_renewal"]["customers"] == 12
    assert report["q3_renewal"]["total_ltv"] == 423000.0
    assert report["q3_renewal"]["service_customers"] == 3
    assert report["q3_renewal"]["service_ltv"] == 125000.0
    assert report["q3_renewal"]["service_pct"] == 29.55
    assert report["q4_sources"][0]["source"] == "Paid Search"
    assert len(report["q5_high_sev_tickets"]) == 7


def test_all_invalid_leads_batch_rejected_without_emptying_queues(tmp_path, caplog):
    import shutil

    # Prepare a bad raw extract copy with all 259 emails blanked out
    bad_raw = tmp_path / "bad_raw"
    bad_raw.mkdir()
    for fname in RAW_FILES.values():
        shutil.copy2(PROJECT_ROOT / "data" / "raw" / fname, bad_raw / fname)

    with (PROJECT_ROOT / "data" / "raw" / "leads.csv").open(
        "r", encoding="utf-8-sig", newline=""
    ) as fh:
        reader = csv.DictReader(fh)
        fieldnames = list(reader.fieldnames)
        blanked_rows = [{**row, "email": ""} for row in reader]

    with (bad_raw / "leads.csv").open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(blanked_rows)

    # 1. Existing destination: publish Nov 16, then fail Nov 17 all-invalid batch
    out_dir = tmp_path / "output"
    db_path = out_dir / "warehouse.db"
    run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)

    csvs_before = _read_all_csv_bytes(out_dir)
    conn = sqlite3.connect(db_path)
    routing_before = conn.execute("SELECT * FROM lead_routing ORDER BY lead_id").fetchall()
    snaps_before = conn.execute(
        "SELECT * FROM fact_lead_lifecycle_snapshots ORDER BY as_of_date, lead_id"
    ).fetchall()
    runs_before = conn.execute(
        "SELECT run_id, as_of_date, status FROM etl_runs ORDER BY run_id"
    ).fetchall()
    conn.close()

    caplog.clear()
    with pytest.raises(EmptyLeadsBatchError) as exc_info:
        run_pipeline(as_of_date=NEXT_DAY, raw_dir=bad_raw, output_dir=out_dir, db_path=db_path)

    msg = str(exc_info.value)
    assert "2026-11-17" in msg
    assert "259" in msg
    assert "missing_email=259" in msg
    # Raw payloads must stay out of error messages and console logs
    assert "Zen Studio 41" not in msg
    assert "Zen Studio 41" not in caplog.text

    # Isolated failed-run report preserved for operator traceability
    failed_reports = list((out_dir / ".failed_runs").glob("failed_leads_2026-11-17*.csv"))
    assert len(failed_reports) == 1
    with failed_reports[0].open("r", encoding="utf-8", newline="") as fh:
        assert len(list(csv.DictReader(fh))) == 259

    # Previous live tables, snapshots, runs, and all 11 CSVs are completely untouched
    assert _read_all_csv_bytes(out_dir) == csvs_before
    conn = sqlite3.connect(db_path)
    assert conn.execute("SELECT * FROM lead_routing ORDER BY lead_id").fetchall() == routing_before
    assert (
        conn.execute(
            "SELECT * FROM fact_lead_lifecycle_snapshots ORDER BY as_of_date, lead_id"
        ).fetchall()
        == snaps_before
    )
    assert (
        conn.execute("SELECT run_id, as_of_date, status FROM etl_runs ORDER BY run_id").fetchall()
        == runs_before
    )
    conn.close()

    # 2. Fresh destination: no live warehouse, queues, or rejects.csv published
    fresh_out = tmp_path / "fresh_output"
    fresh_db = fresh_out / "warehouse.db"
    with pytest.raises(EmptyLeadsBatchError):
        run_pipeline(as_of_date=AS_OF, raw_dir=bad_raw, output_dir=fresh_out, db_path=fresh_db)
    assert not fresh_db.exists()
    assert not (fresh_out / "rejects.csv").exists()
    assert list((fresh_out / "queues").glob("*.csv")) == []

    # 3. Single valid survivor succeeds
    one_good_raw = tmp_path / "one_good_raw"
    shutil.copytree(bad_raw, one_good_raw)
    one_good_rows = list(blanked_rows)
    one_good_rows[0] = {**one_good_rows[0], "email": "survivor@zen-studio-41.example.com"}
    with (one_good_raw / "leads.csv").open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(one_good_rows)

    one_out = tmp_path / "one_out"
    res_one = run_pipeline(
        as_of_date=AS_OF, raw_dir=one_good_raw, output_dir=one_out, db_path=one_out / "warehouse.db"
    )
    assert res_one["routed_leads"] == 1

    # 4. Corrected retry on original destination succeeds cleanly
    res_fixed = run_pipeline(as_of_date=NEXT_DAY, output_dir=out_dir, db_path=db_path)
    assert res_fixed["snapshot_status"] == "published"
    assert res_fixed["routed_leads"] == 240


def test_missing_or_empty_warehouse_during_recovery_preserves_evidence(tmp_path, monkeypatch):
    import shutil

    out_dir = tmp_path / "output"
    custom_db = tmp_path / "custom_db_dir" / "warehouse_custom.db"
    cfg_nov17 = _write_rules(
        tmp_path, "rules_v11.yaml", rule_version="1.1.0", effective_date="2026-11-17", sql_score=70
    )

    # 1. Publish Nov 16, then publish Nov 17 with a cleanup interruption on first cleanup step
    run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=custom_db)

    real_remove = load_mod._remove_path

    def fail_cleanup(_path):
        raise OSError("Simulated cleanup interruption leaving staging, backup, and manifest")

    monkeypatch.setattr(load_mod, "_remove_path", fail_cleanup)
    res_nov17 = run_pipeline(
        as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=custom_db
    )
    monkeypatch.setattr(load_mod, "_remove_path", real_remove)

    committed_run_id = res_nov17["run_id"]
    manifest_path = out_dir / MANIFEST_FILENAME
    assert manifest_path.exists()
    manifest_data = json.loads(manifest_path.read_text(encoding="utf-8"))
    backup_dir = Path(manifest_data["backup_dir"])
    staging_dir = Path(manifest_data["staging_dir"])
    assert backup_dir.exists() and staging_dir.exists()

    nov17_csvs = _read_all_csv_bytes(out_dir)

    # 2. Temporarily move ONLY the database aside -> recovery MUST NOT roll back or create a replacement DB
    moved_db = tmp_path / "moved_warehouse.db"
    shutil.move(str(custom_db), str(moved_db))
    assert not custom_db.exists()

    with pytest.raises(load_mod.PublicationError) as exc_missing:
        run_pipeline(
            as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=custom_db
        )

    err_text = str(exc_missing.value)
    assert committed_run_id in err_text
    assert str(custom_db.resolve()) in err_text
    assert not custom_db.exists()  # mode=ro must never silently create an empty replacement DB
    assert _read_all_csv_bytes(out_dir) == nov17_csvs
    assert manifest_path.exists() and backup_dir.exists() and staging_dir.exists()

    # 3. Empty/uninitialized DB missing etl_runs table during pending recovery is also unverifiable
    sqlite3.connect(custom_db).close()
    with pytest.raises(load_mod.PublicationError) as exc_no_table:
        run_pipeline(
            as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=custom_db
        )
    assert committed_run_id in str(exc_no_table.value)
    assert _read_all_csv_bytes(out_dir) == nov17_csvs
    assert manifest_path.exists() and backup_dir.exists()
    custom_db.unlink()

    # 4. Restore the original database and retry -> committed run finishes cleanup and preserves Nov 17
    shutil.move(str(moved_db), str(custom_db))
    res_restored = run_pipeline(
        as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=out_dir, db_path=custom_db
    )
    assert res_restored["recovery_state"] == "cleaned_committed"
    assert res_restored["snapshot_status"] == "replayed_noop"
    assert _read_all_csv_bytes(out_dir) == nov17_csvs
    assert not manifest_path.exists() and not backup_dir.exists() and not staging_dir.exists()


def test_cross_directory_recovery_and_legacy_manifest_support(tmp_path, monkeypatch):
    import subprocess
    import sys

    dir_a = tmp_path / "dir_a"
    dir_b = tmp_path / "dir_b"
    dir_a.mkdir()
    dir_b.mkdir()

    abs_out = (dir_a / "output").resolve()
    abs_db = (abs_out / "warehouse.db").resolve()
    cfg_nov17 = _write_rules(
        tmp_path, "rules_v11.yaml", rule_version="1.1.0", effective_date="2026-11-17", sql_score=70
    )

    # 1. Publish Nov 16 baseline
    run_pipeline(as_of_date=AS_OF, output_dir=abs_out, db_path=abs_db)

    # 2. Launch worker in dir_a using RELATIVE output_dir and db_path, stop after 1st replacement
    child_code = (
        "import os, time, sys\n"
        f"sys.path.insert(0, {str(PROJECT_ROOT)!r})\n"
        "from datetime import date\n"
        "from pathlib import Path\n"
        "import src.load as load_mod\n"
        "from src.pipeline import run_pipeline\n"
        "real_replace = os.replace\n"
        "count = {'n': 0}\n"
        "def hook(src, dst):\n"
        "    real_replace(src, dst)\n"
        "    count['n'] += 1\n"
        "    if count['n'] == 1:\n"
        "        print('REPLACED_ONE_REL', flush=True)\n"
        "        time.sleep(30)\n"
        "load_mod._replace_file = hook\n"
        f"run_pipeline(as_of_date=date(2026, 11, 17), config_path=Path({str(cfg_nov17)!r}), "
        "output_dir=Path('output'), db_path=Path('output/warehouse.db'))\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", child_code],
        cwd=str(dir_a),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        line = proc.stdout.readline().strip()
        assert line == "REPLACED_ONE_REL", (
            f"Unexpected child output: {line!r} stderr={proc.stderr.read()!r}"
        )
        proc.kill()
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)

    # 3. Retry from dir_b against the same destination using absolute paths
    monkeypatch.chdir(dir_b)
    res_retry = run_pipeline(
        as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=abs_out, db_path=abs_db
    )
    assert res_retry["recovery_state"] == "rolled_back_uncommitted"
    assert res_retry["snapshot_status"] == "published"
    assert list(dir_b.iterdir()) == []
    assert not (abs_out / MANIFEST_FILENAME).exists()
    assert list(abs_out.glob(".staging_*")) == []
    assert list(abs_out.glob(".backup_*")) == []

    clean_out = tmp_path / "clean_nov17"
    run_pipeline(
        as_of_date=NEXT_DAY,
        config_path=cfg_nov17,
        output_dir=clean_out,
        db_path=clean_out / "warehouse.db",
    )
    assert _read_all_csv_bytes(abs_out) == _read_all_csv_bytes(clean_out)

    # Repeatable rerun & preserved Nov 16 snapshots
    assert (
        run_pipeline(
            as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=abs_out, db_path=abs_db
        )["snapshot_status"]
        == "replayed_noop"
    )
    conn = sqlite3.connect(abs_db)
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM fact_lead_lifecycle_snapshots WHERE as_of_date='2026-11-16'"
        ).fetchone()[0]
        == 240
    )
    conn.close()

    # 4. Committed cleanup retry started from dir_a with relative paths, finished from dir_b
    monkeypatch.chdir(dir_a)
    real_remove = load_mod._remove_path
    monkeypatch.setattr(
        load_mod, "_remove_path", lambda _p: (_ for _ in ()).throw(OSError("cleanup interrupted"))
    )
    res_comm = run_pipeline(
        as_of_date=NEXT_DAY,
        config_path=cfg_nov17,
        output_dir=Path("output"),
        db_path=Path("output/warehouse.db"),
    )
    assert res_comm["cleanup_warning"] is not None
    monkeypatch.setattr(load_mod, "_remove_path", real_remove)

    monkeypatch.chdir(dir_b)
    res_clean_b = run_pipeline(
        as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=abs_out, db_path=abs_db
    )
    assert res_clean_b["recovery_state"] == "cleaned_committed"
    assert list(dir_b.iterdir()) == []
    assert not (abs_out / MANIFEST_FILENAME).exists()

    # 5. Legacy manifest with relative paths reconstructed safely from destination + run_id + known exports
    legacy_run = "legacy12345"
    leg_staging = abs_out / f".staging_{legacy_run}"
    leg_backup = abs_out / f".backup_{legacy_run}"
    (leg_backup / "queues").mkdir(parents=True)
    leg_staging.mkdir(parents=True)
    svc_file = abs_out / "queues" / "service.csv"
    orig_svc_bytes = svc_file.read_bytes()
    (leg_backup / "queues" / "service.csv").write_bytes(orig_svc_bytes)
    svc_file.write_text("CORRUPTED_BY_LEGACY_RUN", encoding="utf-8")

    legacy_manifest = {
        "run_id": legacy_run,
        "as_of_date": "2026-11-17",
        "output_dir": str(abs_out),
        "db_path": str(abs_db),
        "staging_dir": f"output/.staging_{legacy_run}",
        "backup_dir": f"output/.backup_{legacy_run}",
        "targets": [
            {
                "live_path": "output/queues/service.csv",
                "backup_rel": "queues\\service.csv",
                "was_absent": False,
            }
        ],
    }
    (abs_out / MANIFEST_FILENAME).write_text(json.dumps(legacy_manifest), encoding="utf-8")

    res_legacy = run_pipeline(
        as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=abs_out, db_path=abs_db
    )
    assert res_legacy["recovery_state"] == "rolled_back_uncommitted"
    assert svc_file.read_bytes() == orig_svc_bytes
    assert list(dir_b.iterdir()) == []

    # 6. Ambiguous / outside-root legacy target stops with PublicationError and retains manifest
    bad_legacy = {
        "run_id": "badlegacy",
        "as_of_date": "2026-11-17",
        "output_dir": str(abs_out),
        "db_path": str(abs_db),
        "staging_dir": "output/.staging_badlegacy",
        "backup_dir": "output/.backup_badlegacy",
        "targets": [{"live_path": "../escape.csv", "backup_rel": None, "was_absent": True}],
    }
    (abs_out / MANIFEST_FILENAME).write_text(json.dumps(bad_legacy), encoding="utf-8")
    with pytest.raises(load_mod.PublicationError):
        run_pipeline(as_of_date=NEXT_DAY, config_path=cfg_nov17, output_dir=abs_out, db_path=abs_db)
    assert (abs_out / MANIFEST_FILENAME).exists()
