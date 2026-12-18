"""CLI orchestrator for the CRM Lifecycle ETL pipeline."""

from __future__ import annotations

import argparse
import logging
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Any, Dict

from src.config import load_rules
from src.dedupe import (
    TableStats,
    clean_and_dedupe_leads,
    clean_and_remap_activities,
    clean_and_remap_opportunities,
    clean_and_remap_orders,
    clean_and_remap_tickets,
)
from src.extract import extract_all
from src.load import export_queues, export_rejects, load_warehouse
from src.routing import route_leads
from src.scoring import compute_lead_scores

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


def run_pipeline(
    as_of_date: date,
    raw_dir: Path = PROJECT_ROOT / "data" / "raw",
    config_path: Path = PROJECT_ROOT / "config" / "rules.yaml",
    output_dir: Path = PROJECT_ROOT / "output",
    db_path: Path | None = None,
    schema_path: Path = PROJECT_ROOT / "sql" / "schema.sql",
) -> Dict[str, Any]:
    """Execute the full Extract -> Clean/Dedupe -> Score/Route -> Load/Export pipeline."""
    resolved_db = db_path if db_path is not None else output_dir / "warehouse.db"
    queues_dir = output_dir / "queues"
    rejects_path = output_dir / "rejects.csv"

    logger.info("Starting CRM Lifecycle ETL (as_of_date=%s)", as_of_date.isoformat())

    # 1. Load rules & extract raw CSVs
    rules = load_rules(config_path)
    raw = extract_all(raw_dir)

    # 2. Clean, deduplicate leads, remap child foreign keys, and quarantine rejects
    leads, id_map, merge_records, lead_rejects, lead_stats = clean_and_dedupe_leads(raw["leads"], as_of_date)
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

    # 3. Score and route every surviving lead
    scores = compute_lead_scores(activities, as_of_date, rules.scoring)
    decisions = route_leads(
        leads=leads,
        activities=activities,
        opportunities=opportunities,
        orders=orders,
        tickets=tickets,
        scores=scores,
        as_of_date=as_of_date,
        rules=rules,
    )

    if len(decisions) != len(leads) or len({d["lead_id"] for d in decisions}) != len(leads):
        raise RuntimeError("Routing invariant failed: every surviving lead must receive exactly one decision.")

    stage_counts = dict(Counter(d["lifecycle_stage"] for d in decisions))
    team_counts_preview = dict(Counter(d["assigned_team"] for d in decisions))

    counts_summary = {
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

    # 4. Load warehouse (validates immutable snapshot before committing)
    snapshot_status = load_warehouse(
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

    # 5. Export deterministic team queues and rejects CSV
    queue_counts = export_queues(queues_dir, leads, decisions)
    reject_count = export_rejects(rejects_path, all_rejects)

    if sum(queue_counts.values()) != len(leads):
        raise RuntimeError("Queue export invariant failed: sum of queue rows != surviving leads.")

    counts_summary["snapshot_status"] = snapshot_status
    counts_summary["exported_rejects"] = reject_count
    counts_summary["queue_counts"] = queue_counts

    logger.info(
        "Completed CRM Lifecycle ETL: routed=%d, total_rejects=%d, snapshot=%s",
        len(decisions),
        reject_count,
        snapshot_status,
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
    as_of_dt = date.fromisoformat(args.as_of_date)
    run_pipeline(
        as_of_date=as_of_dt,
        raw_dir=args.raw_dir,
        config_path=args.config,
        output_dir=args.output_dir,
        db_path=args.db_path,
    )


if __name__ == "__main__":
    main()
