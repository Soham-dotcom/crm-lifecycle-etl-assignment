"""CLI orchestrator for the CRM Lifecycle ETL pipeline."""

from __future__ import annotations

import argparse
import csv
import logging
import os
import sys
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Any, Dict, List

from src.config import load_rules, validate_rule_effective_date
from src.dedupe import (
    RejectRecord,
    TableStats,
    clean_and_dedupe_leads,
    clean_and_remap_activities,
    clean_and_remap_opportunities,
    clean_and_remap_orders,
    clean_and_remap_tickets,
)
from src.extract import EmptyLeadsBatchError, extract_all
from src.load import REJECT_COLUMNS, publish_run
from src.routing import route_leads
from src.scoring import compute_lead_score_details

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _assert_reconciled(table_name: str, stats: TableStats) -> None:
    accounted = stats.accepted_count + stats.merged_count + stats.rejected_count
    if stats.input_count != accounted:
        raise RuntimeError(
            f"Row reconciliation failed for {table_name}: "
            f"input={stats.input_count} != accepted({stats.accepted_count}) + "
            f"merged({stats.merged_count}) + rejected({stats.rejected_count})"
        )


def _write_failed_leads_report(
    output_dir: Path, as_of_iso: str, lead_rejects: List[RejectRecord]
) -> Path:
    """Persist rejected lead rows in an isolated diagnostic file outside live queues/exports."""
    failed_dir = output_dir.resolve() / ".failed_runs"
    failed_dir.mkdir(parents=True, exist_ok=True)
    report_path = failed_dir / f"failed_leads_{as_of_iso}.csv"
    tmp_path = report_path.with_suffix(".csv.tmp")
    sorted_rejects = sorted(
        lead_rejects,
        key=lambda r: (r.source_table, r.record_id, r.original_lead_id, r.reject_reason),
    )
    with tmp_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=REJECT_COLUMNS)
        writer.writeheader()
        for rec in sorted_rejects:
            writer.writerow(
                {
                    "source_table": rec.source_table,
                    "record_id": rec.record_id,
                    "original_lead_id": rec.original_lead_id,
                    "reject_reason": rec.reject_reason,
                    "raw_payload": rec.raw_payload,
                }
            )
    os.replace(tmp_path, report_path)
    return report_path


def run_pipeline(
    as_of_date: date,
    raw_dir: Path = PROJECT_ROOT / "data" / "raw",
    config_path: Path = PROJECT_ROOT / "config" / "rules.yaml",
    output_dir: Path = PROJECT_ROOT / "output",
    db_path: Path | None = None,
    schema_path: Path = PROJECT_ROOT / "sql" / "schema.sql",
) -> Dict[str, Any]:
    """Execute the full Extract -> Clean/Dedupe -> Score/Route -> Publish pipeline."""
    resolved_db = db_path if db_path is not None else output_dir / "warehouse.db"

    logger.info("Starting CRM Lifecycle ETL (as_of_date=%s)", as_of_date.isoformat())

    # 1. Load rules and enforce effective_date immediately before touching data
    rules = load_rules(config_path)
    validate_rule_effective_date(as_of_date, rules)

    # 2. Extract and validate headers on all five CSVs
    raw = extract_all(raw_dir)

    # 3. Clean, deduplicate leads, remap child foreign keys, and quarantine rejects
    leads, id_map, merge_records, lead_rejects, lead_stats = clean_and_dedupe_leads(
        raw["leads"], as_of_date
    )
    if len(leads) == 0:
        reason_counts = Counter(r.reject_reason for r in lead_rejects)
        reason_summary = (
            ", ".join(f"{reason}={cnt}" for reason, cnt in sorted(reason_counts.items())) or "none"
        )
        report_note = ""
        try:
            report_path = _write_failed_leads_report(
                output_dir, as_of_date.isoformat(), lead_rejects
            )
            report_note = f" Diagnostic rejects saved to {report_path}."
        except OSError as exc:
            logger.warning("Could not write isolated failed-run report: %s", exc)
        raise EmptyLeadsBatchError(
            f"Zero surviving leads for as_of_date={as_of_date.isoformat()} "
            f"(input={lead_stats.input_count}, rejected={lead_stats.rejected_count}, "
            f"reasons: {reason_summary}). Refusing to empty live queues.{report_note}"
        )

    valid_lead_ids = {r["lead_id"] for r in leads}

    activities, act_rejects, act_stats = clean_and_remap_activities(
        raw["activities"], valid_lead_ids, id_map, as_of_date
    )
    opportunities, opp_rejects, opp_stats = clean_and_remap_opportunities(
        raw["opportunities"], valid_lead_ids, id_map
    )
    orders, ord_rejects, ord_stats = clean_and_remap_orders(
        raw["orders"], valid_lead_ids, id_map, as_of_date
    )
    tickets, tkt_rejects, tkt_stats = clean_and_remap_tickets(
        raw["tickets"], valid_lead_ids, id_map, as_of_date
    )

    for name, st in (
        ("leads", lead_stats),
        ("activities", act_stats),
        ("opportunities", opp_stats),
        ("orders", ord_stats),
        ("tickets", tkt_stats),
    ):
        _assert_reconciled(name, st)

    all_rejects = lead_rejects + act_rejects + opp_rejects + ord_rejects + tkt_rejects

    # 4. Score (with breakdowns) and route every surviving lead
    scores, score_breakdowns = compute_lead_score_details(activities, as_of_date, rules.scoring)
    decisions = route_leads(
        leads=leads,
        activities=activities,
        opportunities=opportunities,
        orders=orders,
        tickets=tickets,
        scores=scores,
        as_of_date=as_of_date,
        rules=rules,
        score_breakdowns=score_breakdowns,
    )

    if len(decisions) != len(leads) or len({d["lead_id"] for d in decisions}) != len(leads):
        raise RuntimeError(
            "Routing invariant failed: every surviving lead must receive exactly one decision."
        )

    stage_counts = dict(Counter(d["lifecycle_stage"] for d in decisions))
    team_counts_preview = dict(Counter(d["assigned_team"] for d in decisions))

    counts_summary: Dict[str, Any] = {
        "as_of_date": as_of_date.isoformat(),
        "rule_version": rules.rule_version,
        "tables": {
            "leads": lead_stats.as_dict(),
            "activities": act_stats.as_dict(),
            "opportunities": opp_stats.as_dict(),
            "orders": ord_stats.as_dict(),
            "tickets": tkt_stats.as_dict(),
        },
        "total_rejects": len(all_rejects),
        "routed_leads": len(decisions),
        "stages": stage_counts,
        "teams": team_counts_preview,
    }

    # 5. Publish warehouse and CSV exports consistently under writer guard
    pub_result = publish_run(
        output_dir=output_dir,
        db_path=resolved_db,
        schema_path=schema_path,
        as_of_date=as_of_date.isoformat(),
        rule_version=rules.rule_version,
        leads=leads,
        merge_records=merge_records,
        activities=activities,
        opportunities=opportunities,
        orders=orders,
        tickets=tickets,
        decisions=decisions,
        rejects=all_rejects,
        counts_summary=counts_summary,
    )

    counts_summary.update(pub_result)

    logger.info(
        "Completed CRM Lifecycle ETL: run_id=%s routed=%d total_rejects=%d snapshot=%s live_updated=%s",
        pub_result["run_id"],
        len(decisions),
        len(all_rejects),
        pub_result["snapshot_status"],
        pub_result["live_updated"],
    )
    return counts_summary


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the CRM Lifecycle ETL pipeline.")
    parser.add_argument(
        "--as-of-date",
        required=True,
        help="Reference date (YYYY-MM-DD) for reproducible lifecycle calculations, e.g. 2026-11-16.",
    )
    parser.add_argument("--raw-dir", type=Path, default=PROJECT_ROOT / "data" / "raw")
    parser.add_argument("--config", type=Path, default=PROJECT_ROOT / "config" / "rules.yaml")
    parser.add_argument("--output-dir", type=Path, default=PROJECT_ROOT / "output")
    parser.add_argument("--db-path", type=Path, default=None)
    return parser


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-5s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    args = build_parser().parse_args()
    try:
        as_of_dt = date.fromisoformat(args.as_of_date)
        run_pipeline(
            as_of_date=as_of_dt,
            raw_dir=args.raw_dir,
            config_path=args.config,
            output_dir=args.output_dir,
            db_path=args.db_path,
        )
    except Exception as exc:
        logger.error("Pipeline failed: %s: %s", type(exc).__name__, exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
