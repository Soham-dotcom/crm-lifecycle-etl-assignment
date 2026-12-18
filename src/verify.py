"""One-command pipeline verifier: dual-run idempotency, integrity, and analytics report."""

from __future__ import annotations

import argparse
import csv
import sqlite3
import sys
import tempfile
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Tuple

from src.pipeline import PROJECT_ROOT, run_pipeline
from src.routing import TEAM_FILENAMES, TEAM_SUPPRESSED

BUSINESS_TABLES: Tuple[str, ...] = (
    "dim_leads",
    "lead_id_map",
    "fact_activities",
    "fact_opportunities",
    "fact_orders",
    "fact_tickets",
    "lead_routing",
    "fact_lead_lifecycle_snapshots",
)


def _snapshot_db_state(db_path: Path) -> Dict[str, Any]:
    conn = sqlite3.connect(db_path)
    try:
        state: Dict[str, Any] = {}
        for tbl in BUSINESS_TABLES:
            rows = conn.execute(f"SELECT * FROM {tbl}").fetchall()
            state[tbl] = sorted(rows)
        reject_rows = conn.execute(
            "SELECT source_table, record_id, original_lead_id, reject_reason, raw_payload "
            "FROM etl_rejects ORDER BY source_table, record_id, original_lead_id, reject_reason"
        ).fetchall()
        state["etl_rejects"] = reject_rows
        return state
    finally:
        conn.close()


def _snapshot_csv_bytes(output_dir: Path) -> Dict[str, bytes]:
    files = sorted((output_dir / "queues").glob("*.csv")) + [output_dir / "rejects.csv"]
    return {p.relative_to(output_dir).as_posix(): p.read_bytes() for p in files}


def _parse_breakdown_sum(breakdown: str) -> float:
    if not breakdown or breakdown == "none":
        return 0.0
    total = 0.0
    for part in breakdown.split(";"):
        _, val = part.strip().split(":", 1)
        total += float(val)
    return round(total, 4)


def verify_pipeline(
    as_of_date: date,
    raw_dir: Path = PROJECT_ROOT / "data" / "raw",
    config_path: Path = PROJECT_ROOT / "config" / "rules.yaml",
    schema_path: Path = PROJECT_ROOT / "sql" / "schema.sql",
) -> Dict[str, Any]:
    """Run the pipeline twice in an isolated temp directory and assert all invariants."""
    as_of_iso = as_of_date.isoformat()

    with tempfile.TemporaryDirectory(prefix="crm_etl_verify_") as tmp:
        out_dir = Path(tmp) / "output"
        db_path = out_dir / "warehouse.db"

        run1 = run_pipeline(
            as_of_date=as_of_date,
            raw_dir=raw_dir,
            config_path=config_path,
            output_dir=out_dir,
            db_path=db_path,
            schema_path=schema_path,
        )
        csv_run1 = _snapshot_csv_bytes(out_dir)
        db_run1 = _snapshot_db_state(db_path)

        run2 = run_pipeline(
            as_of_date=as_of_date,
            raw_dir=raw_dir,
            config_path=config_path,
            output_dir=out_dir,
            db_path=db_path,
            schema_path=schema_path,
        )
        csv_run2 = _snapshot_csv_bytes(out_dir)
        db_run2 = _snapshot_db_state(db_path)

        # 1. Idempotency checks
        if run2["snapshot_status"] != "replayed_noop":
            raise AssertionError(
                f"Expected second run snapshot_status='replayed_noop', got {run2['snapshot_status']}"
            )
        if csv_run1 != csv_run2:
            raise AssertionError("Exported CSV bytes changed between identical Run 1 and Run 2.")
        if db_run1 != db_run2:
            raise AssertionError(
                "Warehouse business tables, snapshots, or rejects changed between Run 1 and Run 2."
            )

        conn = sqlite3.connect(db_path)
        try:
            conn.row_factory = sqlite3.Row

            # 2. SQLite integrity & foreign key checks
            integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
            if integrity != "ok":
                raise AssertionError(f"SQLite integrity_check failed: {integrity}")
            fk_issues = conn.execute("PRAGMA foreign_key_check").fetchall()
            if fk_issues:
                raise AssertionError(
                    f"SQLite foreign_key_check found {len(fk_issues)} violation(s)."
                )

            # 3. Active reporting date matches requested --as-of-date
            active_date = conn.execute("SELECT MAX(as_of_date) FROM lead_routing").fetchone()[0]
            if active_date != as_of_iso:
                raise AssertionError(
                    f"Active reporting date in lead_routing ({active_date}) != requested date ({as_of_iso})."
                )

            # 4. ID remapping & lead assignment checks
            merged_ids = {
                r[0] for r in conn.execute("SELECT original_lead_id FROM lead_id_map").fetchall()
            }
            for tbl in ("fact_activities", "fact_opportunities", "fact_orders", "fact_tickets"):
                stray = conn.execute(
                    f"SELECT COUNT(*) FROM {tbl} WHERE lead_id IN (SELECT original_lead_id FROM lead_id_map)"
                ).fetchone()[0]
                if stray != 0:
                    raise AssertionError(f"Table {tbl} still references {stray} merged lead_id(s).")

            surviving_ids = {r[0] for r in conn.execute("SELECT lead_id FROM dim_leads").fetchall()}
            routed_ids = {r[0] for r in conn.execute("SELECT lead_id FROM lead_routing").fetchall()}
            if surviving_ids != routed_ids:
                raise AssertionError("Surviving leads and routed leads do not match 1:1.")

            # 5. Queue CSV checks: 1 assignment per lead, suppression, due dates, score breakdown reconciliation
            expected_files = {f"queues/{fname}" for fname in TEAM_FILENAMES.values()} | {
                "rejects.csv"
            }
            if set(csv_run1.keys()) != expected_files:
                raise AssertionError(f"Unexpected exported file set: {sorted(csv_run1.keys())}")

            queued_ids: List[str] = []
            suppressed_count = 0
            actionable_count = 0
            for team, fname in TEAM_FILENAMES.items():
                qpath = out_dir / "queues" / fname
                with qpath.open("r", encoding="utf-8", newline="") as fh:
                    for row in csv.DictReader(fh):
                        queued_ids.append(row["lead_id"])
                        score = round(float(row["lead_score"]), 4)
                        bd_sum = _parse_breakdown_sum(row["score_breakdown"])
                        if abs(score - bd_sum) > 1e-4:
                            raise AssertionError(
                                f"Score breakdown mismatch for {row['lead_id']}: score={score} vs breakdown={row['score_breakdown']}"
                            )
                        if team == TEAM_SUPPRESSED:
                            suppressed_count += 1
                            if row["action_due_date"] != "":
                                raise AssertionError(
                                    f"Suppressed lead {row['lead_id']} must have blank action_due_date."
                                )
                        else:
                            actionable_count += 1
                            date.fromisoformat(row["action_due_date"])
                            if not row["recommended_action"].strip():
                                raise AssertionError(
                                    f"Missing recommended_action for {row['lead_id']}."
                                )

            if len(queued_ids) != len(surviving_ids) or set(queued_ids) != surviving_ids:
                raise AssertionError("Queued lead_ids do not match surviving leads 1:1.")

            # 6. Execute all 5 Part C analytics queries
            q1 = conn.execute(
                """
                SELECT lifecycle_stage, COUNT(DISTINCT lead_id) AS lead_count
                FROM lead_routing
                WHERE as_of_date = ?
                GROUP BY lifecycle_stage
                ORDER BY lead_count DESC, lifecycle_stage ASC
                """,
                (as_of_iso,),
            ).fetchall()

            q2 = conn.execute(
                """
                SELECT CASE WHEN is_suppressed = 1 THEN 'Audit (Suppressed)' ELSE 'Actionable' END AS queue_type,
                       assigned_team, priority, COUNT(DISTINCT lead_id) AS lead_count
                FROM lead_routing
                WHERE as_of_date = ?
                GROUP BY queue_type, assigned_team, priority
                ORDER BY queue_type ASC, assigned_team ASC,
                         CASE priority WHEN 'Critical' THEN 1 WHEN 'High' THEN 2 WHEN 'Medium' THEN 3 ELSE 4 END
                """,
                (as_of_iso,),
            ).fetchall()

            q3 = conn.execute(
                """
                WITH renewal_base AS (
                    SELECT lead_id, assigned_team, lifetime_value
                    FROM lead_routing
                    WHERE as_of_date = ? AND in_renewal_window = 1
                )
                SELECT COUNT(*) AS customers,
                       ROUND(COALESCE(SUM(lifetime_value), 0.0), 2) AS total_ltv,
                       COUNT(CASE WHEN assigned_team = 'Service' THEN 1 END) AS service_customers,
                       ROUND(COALESCE(SUM(CASE WHEN assigned_team = 'Service' THEN lifetime_value ELSE 0.0 END), 0.0), 2) AS service_ltv,
                       ROUND(
                           100.0 * COALESCE(SUM(CASE WHEN assigned_team = 'Service' THEN lifetime_value ELSE 0.0 END), 0.0)
                           / NULLIF(COALESCE(SUM(lifetime_value), 0.0), 0.0),
                           2
                       ) AS service_pct
                FROM renewal_base
                """,
                (as_of_iso,),
            ).fetchone()

            q4 = conn.execute(
                """
                WITH source_rollup AS (
                    SELECT d.source,
                           SUM(CASE WHEN r.is_customer = 1 OR r.lifecycle_stage IN ('Opportunity', 'Sales-qualified lead (SQL)') THEN 1 ELSE 0 END) AS sql_or_better,
                           COUNT(DISTINCT d.lead_id) AS total_leads
                    FROM dim_leads d
                    JOIN lead_routing r ON d.lead_id = r.lead_id
                    WHERE r.as_of_date = ?
                    GROUP BY d.source
                )
                SELECT RANK() OVER (ORDER BY (1.0 * sql_or_better / NULLIF(total_leads, 0)) DESC) AS rnk,
                       source, sql_or_better, total_leads,
                       ROUND(100.0 * sql_or_better / NULLIF(total_leads, 0), 2) AS pct
                FROM source_rollup
                ORDER BY rnk ASC, source ASC
                """,
                (as_of_iso,),
            ).fetchall()

            q5 = conn.execute(
                """
                SELECT r.lead_id, d.company, r.lifetime_value
                FROM lead_routing r
                JOIN dim_leads d ON d.lead_id = r.lead_id
                WHERE r.as_of_date = ?
                  AND r.is_customer = 1
                  AND EXISTS (
                      SELECT 1 FROM fact_tickets t
                      WHERE t.lead_id = r.lead_id
                        AND t.status IN ('Open', 'Pending', 'Escalated')
                        AND t.severity = 'High'
                  )
                ORDER BY r.lifetime_value DESC, r.lead_id ASC
                """,
                (as_of_iso,),
            ).fetchall()

            return {
                "as_of_date": as_of_iso,
                "rule_version": run1["rule_version"],
                "tables": run1["tables"],
                "total_rejects": run1["total_rejects"],
                "merged_leads": len(merged_ids),
                "actionable_leads": actionable_count,
                "suppressed_leads": suppressed_count,
                "q1_stages": [dict(r) for r in q1],
                "q2_workload": [dict(r) for r in q2],
                "q3_renewal": dict(q3),
                "q4_sources": [dict(r) for r in q4],
                "q5_high_sev_tickets": [dict(r) for r in q5],
            }
        finally:
            conn.close()


def _print_report(report: Dict[str, Any]) -> None:
    print(
        f"=== CRM Lifecycle ETL Verification PASSED ({report['as_of_date']}, rules v{report['rule_version']}) ==="
    )
    print("Source Reconciliation:")
    for tbl, st in report["tables"].items():
        print(
            f"  {tbl:<14} input={st['input']:<4} accepted={st['accepted']:<4} "
            f"merged={st['merged']:<3} rejected={st['rejected']}"
        )
    print(
        f"Routing: {report['actionable_leads']} actionable + {report['suppressed_leads']} suppressed "
        f"= {report['actionable_leads'] + report['suppressed_leads']} total | rejects={report['total_rejects']}"
    )
    q3 = report["q3_renewal"]
    pct_str = "N/A" if q3["service_pct"] is None else f"{q3['service_pct']}%"
    print(
        f"Renewal Window: {q3['customers']} customers, ${q3['total_ltv']:,.2f} LTV "
        f"(Service-held: {q3['service_customers']} customers, ${q3['service_ltv']:,.2f}, {pct_str})"
    )
    top_src = report["q4_sources"][0]
    print(
        f"Top Source (SQL+): {top_src['source']} ({top_src['sql_or_better']}/{top_src['total_leads']}, {top_src['pct']}%)"
    )
    q5 = report["q5_high_sev_tickets"]
    leader = f"{q5[0]['lead_id']} (${q5[0]['lifetime_value']:,.0f})" if q5 else "none"
    print(f"High-Severity Unresolved Tickets: {len(q5)} customers (top: {leader})")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Verify CRM Lifecycle ETL idempotency, integrity, and SQL results."
    )
    parser.add_argument(
        "--as-of-date", required=True, help="Reference date (YYYY-MM-DD), e.g. 2026-11-16."
    )
    parser.add_argument("--raw-dir", type=Path, default=PROJECT_ROOT / "data" / "raw")
    parser.add_argument("--config", type=Path, default=PROJECT_ROOT / "config" / "rules.yaml")
    args = parser.parse_args()

    try:
        report = verify_pipeline(
            as_of_date=date.fromisoformat(args.as_of_date),
            raw_dir=args.raw_dir,
            config_path=args.config,
        )
        _print_report(report)
    except Exception as exc:
        print(f"VERIFICATION FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
