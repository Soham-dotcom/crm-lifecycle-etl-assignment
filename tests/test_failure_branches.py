"""Targeted tests for config validation, quarantine branches, manifest guards, and CLI exits."""

import json
import subprocess
import sys
from datetime import date

import pytest
import yaml

import src.load as load_mod
from src.clean import (
    clean_activity_type,
    clean_company_size,
    clean_lead_status,
    clean_name,
    clean_opp_stage,
    clean_phone,
    clean_text,
    clean_ticket_severity,
    clean_ticket_status,
    parse_date,
)
from src.config import load_rules
from src.dedupe import (
    clean_and_dedupe_leads,
    clean_and_remap_activities,
    clean_and_remap_opportunities,
    clean_and_remap_orders,
    clean_and_remap_tickets,
)
from src.load import MANIFEST_FILENAME, PublicationError, recover_unfinished_publication
from src.pipeline import PROJECT_ROOT, run_pipeline

AS_OF = date(2026, 11, 16)
BASE_RULES_RAW = yaml.safe_load(
    (PROJECT_ROOT / "config" / "rules.yaml").read_text(encoding="utf-8")
)


def test_clean_none_and_blank_branches():
    assert parse_date(None) is None
    assert clean_phone(None) is None
    assert clean_company_size(None) is None
    assert clean_company_size("not_an_int") is None
    assert clean_lead_status(None) is None
    assert clean_name(None) == ""
    assert clean_text(None) is None
    assert clean_activity_type(None) is None
    assert clean_opp_stage(None) is None
    assert clean_ticket_status(None) is None
    assert clean_ticket_severity(None) is None


@pytest.mark.parametrize(
    "mutator,match",
    [
        (lambda d: "not_a_dict", "YAML mapping"),
        (lambda d: {**d, "rule_version": "  "}, "rule_version is required"),
        (lambda d: {**d, "scoring": {**d["scoring"], "weights": {"call": -1}}}, "non-negative"),
        (
            lambda d: {**d, "scoring": {**d["scoring"], "stale_weight_multiplier": 1.5}},
            "recency parameters",
        ),
        (
            lambda d: {**d, "thresholds": {**d["thresholds"], "sql_score": 20, "mql_score": 25}},
            "mql_score < sql_score",
        ),
        (
            lambda d: {
                **d,
                "thresholds": {
                    **d["thresholds"],
                    "renewal_critical_days": 90,
                    "renewal_window_days": 60,
                },
            },
            "renewal_critical_days",
        ),
        (lambda d: {**d, "action_due_offsets_days": "bad"}, "action_due_offsets_days"),
        (
            lambda d: {**d, "action_due_offsets_days": {"Critical": 0, "High": 1, "Medium": 3}},
            "Missing action_due_offsets_days",
        ),
        (
            lambda d: {
                **d,
                "action_due_offsets_days": {**d["action_due_offsets_days"], "High": True},
            },
            "non-negative integer",
        ),
        (
            lambda d: {**d, "action_due_offsets_days": {**d["action_due_offsets_days"], "Low": -2}},
            "non-negative integer",
        ),
    ],
)
def test_config_validation_failure_branches(tmp_path, mutator, match):
    with pytest.raises(FileNotFoundError):
        load_rules(tmp_path / "nonexistent.yaml")

    bad_cfg = tmp_path / "bad.yaml"
    mutated = mutator(json.loads(json.dumps(BASE_RULES_RAW)))
    bad_cfg.write_text(yaml.safe_dump(mutated), encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        load_rules(bad_cfg)


def test_dedupe_all_quarantine_and_backfill_branches():
    raw_leads = [
        {"lead_id": "", "email": "a@b.com", "created_date": "2026-01-01", "lead_status": "New"},
        {
            "lead_id": "L1",
            "first_name": "A",
            "last_name": "B",
            "email": "ok@acme.com",
            "country": "",
            "source": "",
            "created_date": "2026-01-01",
            "lead_status": "New",
        },
        {
            "lead_id": "L1",
            "email": "dup_id@acme.com",
            "created_date": "2026-01-02",
            "lead_status": "New",
        },
        {
            "lead_id": "L2",
            "first_name": "A",
            "last_name": "B",
            "email": "ok@acme.com",
            "country": "India",
            "source": "Referral",
            "created_date": "2026-02-01",
            "lead_status": "New",
        },
        {
            "lead_id": "L3",
            "email": "bad_dt@acme.com",
            "created_date": "invalid",
            "lead_status": "New",
        },
        {
            "lead_id": "L4",
            "email": "fut_dt@acme.com",
            "created_date": "2026-12-01",
            "lead_status": "New",
        },
        {
            "lead_id": "L5",
            "email": "bad_st@acme.com",
            "created_date": "2026-01-01",
            "lead_status": "UnknownStatus",
        },
    ]
    leads, id_map, _, lead_rejs, _ = clean_and_dedupe_leads(raw_leads, AS_OF)
    assert len(leads) == 1
    assert leads[0]["country"] == "India"
    assert leads[0]["source"] == "Referral"
    assert {r.reject_reason for r in lead_rejs} == {
        "missing_lead_id",
        "duplicate_lead_id",
        "invalid_created_date",
        "future_created_date",
        "invalid_lead_status",
    }
    valid_ids = {"L1"}

    # Activities quarantine branches
    _, act_rejs, _ = clean_and_remap_activities(
        [
            {
                "activity_id": "",
                "lead_id": "L1",
                "activity_type": "call",
                "activity_date": "2026-10-01",
            },
            {
                "activity_id": "A1",
                "lead_id": "L1",
                "activity_type": "invalid_type",
                "activity_date": "2026-10-01",
            },
            {
                "activity_id": "A2",
                "lead_id": "L1",
                "activity_type": "call",
                "activity_date": "bad_date",
            },
        ],
        valid_ids,
        id_map,
        AS_OF,
    )
    assert {r.reject_reason for r in act_rejs} == {
        "missing_activity_id",
        "invalid_activity_type",
        "invalid_activity_date",
    }

    # Opportunities quarantine branches
    _, opp_rejs, _ = clean_and_remap_opportunities(
        [
            {
                "opp_id": "",
                "lead_id": "L1",
                "stage": "Proposal",
                "amount": "100",
                "close_date": "2026-12-01",
            },
            {
                "opp_id": "P1",
                "lead_id": "L1",
                "stage": "Proposal",
                "amount": "100",
                "close_date": "2026-12-01",
            },
            {
                "opp_id": "P1",
                "lead_id": "L1",
                "stage": "Proposal",
                "amount": "100",
                "close_date": "2026-12-01",
            },
            {
                "opp_id": "P2",
                "lead_id": "L1",
                "stage": "BadStage",
                "amount": "100",
                "close_date": "2026-12-01",
            },
            {
                "opp_id": "P3",
                "lead_id": "L1",
                "stage": "Proposal",
                "amount": "-5",
                "close_date": "2026-12-01",
            },
            {
                "opp_id": "P4",
                "lead_id": "L1",
                "stage": "Proposal",
                "amount": "100",
                "close_date": "bad",
            },
            {
                "opp_id": "P5",
                "lead_id": "L999",
                "stage": "Proposal",
                "amount": "100",
                "close_date": "2026-12-01",
            },
        ],
        valid_ids,
        id_map,
    )
    assert {r.reject_reason for r in opp_rejs} == {
        "missing_opp_id",
        "duplicate_opp_id",
        "invalid_stage",
        "invalid_amount",
        "invalid_close_date",
        "orphan_or_rejected_lead_id",
    }

    # Orders quarantine branches
    _, ord_rejs, _ = clean_and_remap_orders(
        [
            {
                "order_id": "",
                "lead_id": "L1",
                "order_date": "2026-10-01",
                "amount": "100",
                "contract_end_date": "2027-10-01",
            },
            {
                "order_id": "O1",
                "lead_id": "L1",
                "order_date": "2026-10-01",
                "amount": "100",
                "contract_end_date": "2027-10-01",
            },
            {
                "order_id": "O1",
                "lead_id": "L1",
                "order_date": "2026-10-01",
                "amount": "100",
                "contract_end_date": "2027-10-01",
            },
            {
                "order_id": "O2",
                "lead_id": "L1",
                "order_date": "bad",
                "amount": "100",
                "contract_end_date": "2027-10-01",
            },
            {
                "order_id": "O3",
                "lead_id": "L1",
                "order_date": "2026-12-01",
                "amount": "100",
                "contract_end_date": "2027-10-01",
            },
            {
                "order_id": "O4",
                "lead_id": "L1",
                "order_date": "2026-10-01",
                "amount": "100",
                "contract_end_date": "bad",
            },
            {
                "order_id": "O5",
                "lead_id": "L1",
                "order_date": "2026-10-01",
                "amount": "100",
                "contract_end_date": "2026-09-01",
            },
            {
                "order_id": "O6",
                "lead_id": "L1",
                "order_date": "2026-10-01",
                "amount": "0",
                "contract_end_date": "2027-10-01",
            },
        ],
        valid_ids,
        id_map,
        AS_OF,
    )
    assert {r.reject_reason for r in ord_rejs} == {
        "missing_order_id",
        "duplicate_order_id",
        "invalid_order_date",
        "future_order_date",
        "invalid_contract_end_date",
        "contract_end_before_order_date",
        "invalid_amount",
    }

    # Tickets quarantine branches
    _, tkt_rejs, _ = clean_and_remap_tickets(
        [
            {
                "ticket_id": "",
                "lead_id": "L1",
                "opened_date": "2026-10-01",
                "status": "Open",
                "severity": "High",
            },
            {
                "ticket_id": "T1",
                "lead_id": "L1",
                "opened_date": "2026-10-01",
                "status": "Open",
                "severity": "High",
            },
            {
                "ticket_id": "T1",
                "lead_id": "L1",
                "opened_date": "2026-10-01",
                "status": "Open",
                "severity": "High",
            },
            {
                "ticket_id": "T2",
                "lead_id": "L1",
                "opened_date": "bad",
                "status": "Open",
                "severity": "High",
            },
            {
                "ticket_id": "T3",
                "lead_id": "L1",
                "opened_date": "2026-12-01",
                "status": "Open",
                "severity": "High",
            },
            {
                "ticket_id": "T4",
                "lead_id": "L1",
                "opened_date": "2026-10-01",
                "status": "Bad",
                "severity": "High",
            },
            {
                "ticket_id": "T5",
                "lead_id": "L1",
                "opened_date": "2026-10-01",
                "status": "Open",
                "severity": "Bad",
            },
        ],
        valid_ids,
        id_map,
        AS_OF,
    )
    assert {r.reject_reason for r in tkt_rejs} == {
        "missing_ticket_id",
        "duplicate_ticket_id",
        "invalid_opened_date",
        "future_opened_date",
        "invalid_ticket_status",
        "invalid_ticket_severity",
    }


def test_manifest_corrupt_and_post_commit_hook_exception_branches(tmp_path, monkeypatch):
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    db_path = out_dir / "warehouse.db"

    # Corrupt JSON manifest preserves evidence
    (out_dir / MANIFEST_FILENAME).write_text("{corrupt_json", encoding="utf-8")
    with pytest.raises(PublicationError, match="Unreadable recovery manifest"):
        recover_unfinished_publication(out_dir, db_path)
    (out_dir / MANIFEST_FILENAME).unlink()

    # Exception raised AFTER conn.commit() inside _commit_connection resolves as 'committed'
    def commit_then_raise(conn_obj):
        conn_obj.commit()
        raise RuntimeError("Post-commit network blip")

    monkeypatch.setattr(load_mod, "_commit_connection", commit_then_raise)
    res = run_pipeline(as_of_date=AS_OF, output_dir=out_dir, db_path=db_path)
    assert res["snapshot_status"] == "published"
    assert res["cleanup_warning"] is not None
    assert not (out_dir / MANIFEST_FILENAME).exists()


def test_cli_entrypoints_exit_codes(tmp_path):
    out_dir = tmp_path / "cli_out"
    ok_proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "src.pipeline",
            "--as-of-date",
            "2026-11-16",
            "--output-dir",
            str(out_dir),
        ],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert ok_proc.returncode == 0

    bad_proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "src.pipeline",
            "--as-of-date",
            "2026-11-01",
            "--output-dir",
            str(out_dir),
        ],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert bad_proc.returncode == 1
    assert "RuleEffectiveDateError" in bad_proc.stderr

    bad_verify = subprocess.run(
        [sys.executable, "-m", "src.verify", "--as-of-date", "2026-11-01"],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert bad_verify.returncode == 1
    assert "VERIFICATION FAILED" in bad_verify.stderr
