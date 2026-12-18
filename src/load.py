"""Idempotent SQLite warehouse loader, immutable snapshot publisher, and CSV exporters."""

from __future__ import annotations

import csv
import json
import logging
import os
import sqlite3
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

from src.dedupe import RejectRecord
from src.routing import ALL_TEAMS, PRIORITY_ORDER, TEAM_FILENAMES

logger = logging.getLogger(__name__)


class SnapshotConflictError(RuntimeError):
    """Raised when a replay for an already-published as_of_date conflicts with stored decisions."""


QUEUE_COLUMNS = (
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
    "lifecycle_stage",
    "assigned_team",
    "priority",
    "lead_score",
    "is_customer",
    "lifetime_value",
    "latest_order_date",
    "latest_contract_end_date",
    "days_to_expiry",
    "in_renewal_window",
    "routing_reason",
    "as_of_date",
    "rule_version",
)

REJECT_COLUMNS = (
    "source_table",
    "record_id",
    "original_lead_id",
    "reject_reason",
    "raw_payload",
)


def _snapshot_key(row: Dict[str, Any]) -> Tuple[Any, ...]:
    return (
        row["lead_id"],
        row["rule_version"],
        int(row["is_customer"]),
        round(float(row["lifetime_value"]), 2),
        row["days_to_expiry"],
        int(row["in_renewal_window"]),
        round(float(row["lead_score"]), 4),
        row["lifecycle_stage"],
        row["assigned_team"],
        row["priority"],
        row["routing_reason"],
        int(row["is_suppressed"]),
    )


def _write_csv_atomic(path: Path, fieldnames: Tuple[str, ...], rows: List[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    with tmp_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in fieldnames})
    os.replace(tmp_path, path)


def load_warehouse(
    db_path: Path,
    schema_path: Path,
    as_of_date: str,
    rule_version: str,
    leads: List[Dict[str, Any]],
    merge_records: List[Dict[str, str]],
    activities: List[Dict[str, Any]],
    opportunities: List[Dict[str, Any]],
    orders: List[Dict[str, Any]],
    tickets: List[Dict[str, Any]],
    decisions: List[Dict[str, Any]],
    rejects: List[RejectRecord],
    counts_summary: Dict[str, Any],
) -> str:
    """Load cleaned tables into SQLite atomically and publish immutable daily snapshots.

    Returns snapshot status: 'published' or 'replayed_noop'.
    Raises SnapshotConflictError if as_of_date already exists with different decisions.
    """
    db_path.parent.mkdir(parents=True, exist_ok=True)
    schema_sql = schema_path.read_text(encoding="utf-8")

    conn = sqlite3.connect(db_path)
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.executescript(schema_sql)

        # Check immutable snapshot before mutating published state
        existing_rows = conn.execute(
            """
            SELECT lead_id, rule_version, is_customer, lifetime_value, days_to_expiry,
                   in_renewal_window, lead_score, lifecycle_stage, assigned_team,
                   priority, routing_reason, is_suppressed
            FROM fact_lead_lifecycle_snapshots
            WHERE as_of_date = ?
            ORDER BY lead_id
            """,
            (as_of_date,),
        ).fetchall()

        incoming_keys = sorted(_snapshot_key(d) for d in decisions)
        snapshot_status = "published"

        if existing_rows:
            existing_keys = sorted(_snapshot_key(dict(r)) for r in existing_rows)
            if existing_keys != incoming_keys:
                raise SnapshotConflictError(
                    f"Conflicting replay detected for as_of_date={as_of_date}. "
                    "Historical snapshots are immutable; use a new effective date or original inputs/rules."
                )
            snapshot_status = "replayed_noop"
            logger.info("Snapshot for %s already published with identical decisions (no-op).", as_of_date)

        with conn:
            # Refresh current-state tables in reverse FK order
            conn.execute("DELETE FROM lead_routing")
            conn.execute("DELETE FROM fact_tickets")
            conn.execute("DELETE FROM fact_orders")
            conn.execute("DELETE FROM fact_opportunities")
            conn.execute("DELETE FROM fact_activities")
            conn.execute("DELETE FROM lead_id_map")
            conn.execute("DELETE FROM etl_rejects")

            # Preserve dim_leads rows referenced by other snapshot dates; replace current set cleanly
            # Delete only leads not referenced by any snapshot of another date
            conn.execute(
                """
                DELETE FROM dim_leads
                WHERE lead_id NOT IN (
                    SELECT DISTINCT lead_id FROM fact_lead_lifecycle_snapshots
                )
                """
            )

            conn.executemany(
                """
                INSERT INTO dim_leads (
                    lead_id, first_name, last_name, email, phone, company,
                    company_size, industry, country, source, lead_status, created_date, owner
                ) VALUES (
                    :lead_id, :first_name, :last_name, :email, :phone, :company,
                    :company_size, :industry, :country, :source, :lead_status, :created_date, :owner
                )
                ON CONFLICT(lead_id) DO UPDATE SET
                    first_name=excluded.first_name,
                    last_name=excluded.last_name,
                    email=excluded.email,
                    phone=excluded.phone,
                    company=excluded.company,
                    company_size=excluded.company_size,
                    industry=excluded.industry,
                    country=excluded.country,
                    source=excluded.source,
                    lead_status=excluded.lead_status,
                    created_date=excluded.created_date,
                    owner=excluded.owner
                """,
                leads,
            )

            conn.executemany(
                """
                INSERT INTO lead_id_map (original_lead_id, surviving_lead_id, merge_reason)
                VALUES (:original_lead_id, :surviving_lead_id, :merge_reason)
                """,
                merge_records,
            )

            conn.executemany(
                """
                INSERT INTO fact_activities (activity_id, lead_id, activity_type, activity_date)
                VALUES (:activity_id, :lead_id, :activity_type, :activity_date)
                """,
                activities,
            )

            conn.executemany(
                """
                INSERT INTO fact_opportunities (opp_id, lead_id, stage, amount, close_date)
                VALUES (:opp_id, :lead_id, :stage, :amount, :close_date)
                """,
                opportunities,
            )

            conn.executemany(
                """
                INSERT INTO fact_orders (order_id, lead_id, order_date, amount, contract_end_date)
                VALUES (:order_id, :lead_id, :order_date, :amount, :contract_end_date)
                """,
                orders,
            )

            conn.executemany(
                """
                INSERT INTO fact_tickets (ticket_id, lead_id, opened_date, status, severity)
                VALUES (:ticket_id, :lead_id, :opened_date, :status, :severity)
                """,
                tickets,
            )

            conn.executemany(
                """
                INSERT INTO lead_routing (
                    lead_id, as_of_date, rule_version, is_customer, lifetime_value,
                    latest_order_date, latest_contract_end_date, days_to_expiry,
                    in_renewal_window, lead_score, lifecycle_stage, assigned_team,
                    priority, routing_reason, is_suppressed
                ) VALUES (
                    :lead_id, :as_of_date, :rule_version, :is_customer, :lifetime_value,
                    :latest_order_date, :latest_contract_end_date, :days_to_expiry,
                    :in_renewal_window, :lead_score, :lifecycle_stage, :assigned_team,
                    :priority, :routing_reason, :is_suppressed
                )
                """,
                decisions,
            )

            if snapshot_status == "published":
                conn.executemany(
                    """
                    INSERT INTO fact_lead_lifecycle_snapshots (
                        as_of_date, lead_id, rule_version, is_customer, lifetime_value,
                        days_to_expiry, in_renewal_window, lead_score, lifecycle_stage,
                        assigned_team, priority, routing_reason, is_suppressed
                    ) VALUES (
                        :as_of_date, :lead_id, :rule_version, :is_customer, :lifetime_value,
                        :days_to_expiry, :in_renewal_window, :lead_score, :lifecycle_stage,
                        :assigned_team, :priority, :routing_reason, :is_suppressed
                    )
                    """,
                    decisions,
                )

            conn.executemany(
                """
                INSERT INTO etl_rejects (source_table, record_id, original_lead_id, reject_reason, raw_payload)
                VALUES (?, ?, ?, ?, ?)
                """,
                [
                    (r.source_table, r.record_id, r.original_lead_id, r.reject_reason, r.raw_payload)
                    for r in sorted(
                        rejects,
                        key=lambda x: (x.source_table, x.record_id, x.original_lead_id, x.reject_reason),
                    )
                ],
            )

            conn.execute(
                """
                INSERT INTO etl_runs (as_of_date, rule_version, status, counts_json, executed_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    as_of_date,
                    rule_version,
                    "SUCCESS",
                    json.dumps(counts_summary, sort_keys=True),
                    datetime.now(timezone.utc).isoformat(),
                ),
            )

        logger.info(
            "Loaded warehouse %s (leads=%d, activities=%d, opps=%d, orders=%d, tickets=%d, rejects=%d, snapshot=%s)",
            db_path,
            len(leads),
            len(activities),
            len(opportunities),
            len(orders),
            len(tickets),
            len(rejects),
            snapshot_status,
        )
        return snapshot_status
    finally:
        conn.close()


def export_queues(
    queues_dir: Path,
    leads: List[Dict[str, Any]],
    decisions: List[Dict[str, Any]],
) -> Dict[str, int]:
    """Export one deterministic CSV work-queue per team (plus suppressed audit queue)."""
    leads_by_id = {r["lead_id"]: r for r in leads}
    grouped: Dict[str, List[Dict[str, Any]]] = defaultdict(list)

    for dec in decisions:
        lead = leads_by_id[dec["lead_id"]]
        merged = {**lead, **dec}
        grouped[dec["assigned_team"]].append(merged)

    team_counts: Dict[str, int] = {}
    for team in ALL_TEAMS:
        rows = grouped.get(team, [])
        rows.sort(
            key=lambda r: (
                PRIORITY_ORDER.get(r["priority"], 99),
                -float(r["lifetime_value"]),
                -float(r["lead_score"]),
                r["lead_id"],
            )
        )
        out_path = queues_dir / TEAM_FILENAMES[team]
        _write_csv_atomic(out_path, QUEUE_COLUMNS, rows)
        team_counts[team] = len(rows)
        logger.info("Exported queue %-30s -> %-34s (%d rows)", team, out_path.name, len(rows))

    return team_counts


def export_rejects(rejects_path: Path, rejects: List[RejectRecord]) -> int:
    """Export all quarantined records across all sources to output/rejects.csv."""
    sorted_rejects = sorted(
        rejects,
        key=lambda r: (r.source_table, r.record_id, r.original_lead_id, r.reject_reason),
    )
    rows = [
        {
            "source_table": r.source_table,
            "record_id": r.record_id,
            "original_lead_id": r.original_lead_id,
            "reject_reason": r.reject_reason,
            "raw_payload": r.raw_payload,
        }
        for r in sorted_rejects
    ]
    _write_csv_atomic(rejects_path, REJECT_COLUMNS, rows)
    logger.info("Exported rejects -> %s (%d rows)", rejects_path, len(rows))
    return len(rows)
