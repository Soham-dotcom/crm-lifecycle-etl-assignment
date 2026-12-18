"""Transactional SQLite warehouse publisher, writer guard, manifest recovery, and CSV exporters."""

from __future__ import annotations

import csv
import json
import logging
import os
import shutil
import sqlite3
import uuid
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

from src.dedupe import RejectRecord
from src.routing import ALL_TEAMS, PRIORITY_ORDER, TEAM_FILENAMES

logger = logging.getLogger(__name__)


class SnapshotConflictError(RuntimeError):
    """Raised when a replay for an already-published as_of_date conflicts with stored decisions."""


class HistoricalReplayError(RuntimeError):
    """Raised when attempting to run an unpublished older date against a live destination."""


class ConcurrentWriterError(RuntimeError):
    """Raised when another writer currently holds the destination lock."""


class PublicationError(RuntimeError):
    """Raised when staged validation, file publication, or recovery fails."""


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
    "score_breakdown",
    "is_customer",
    "lifetime_value",
    "latest_order_date",
    "latest_contract_end_date",
    "days_to_expiry",
    "in_renewal_window",
    "routing_reason",
    "recommended_action",
    "action_due_date",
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

LOCK_FILENAME = ".etl.lock"
MANIFEST_FILENAME = ".publish_manifest.json"


def _replace_file(src: Path, dst: Path) -> None:
    """Indirection point for atomic file replacement (monkeypatch-friendly for failure tests)."""
    os.replace(src, dst)


def _commit_connection(conn: sqlite3.Connection) -> None:
    """Indirection point for SQLite commit (monkeypatch-friendly for failure tests)."""
    conn.commit()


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


def _write_csv(path: Path, fieldnames: Tuple[str, ...], rows: List[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in fieldnames})


def _write_json_atomic(path: Path, payload: Dict[str, Any]) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


@contextmanager
def destination_lock(output_dir: Path) -> Iterator[Path]:
    """Serialize writers sharing the same output directory using an exclusive lock file."""
    output_dir.mkdir(parents=True, exist_ok=True)
    lock_path = output_dir / LOCK_FILENAME
    try:
        fd = os.open(str(lock_path), os.O_CREAT | os.O_EXCL | os.O_RDWR)
    except FileExistsError as exc:
        raise ConcurrentWriterError(
            f"Destination {output_dir} is locked by another writer ({lock_path})."
        ) from exc

    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {"pid": os.getpid(), "acquired_at": datetime.now(timezone.utc).isoformat()}
                )
            )
        yield lock_path
    finally:
        try:
            lock_path.unlink(missing_ok=True)
        except OSError:
            logger.warning("Failed to remove writer lock %s", lock_path)


def _is_run_committed(db_path: Path, run_id: str) -> bool:
    """Check whether a given run_id was committed with status='SUCCESS' in etl_runs."""
    if not db_path.exists():
        return False
    conn = sqlite3.connect(db_path)
    try:
        table_exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='etl_runs'"
        ).fetchone()
        if not table_exists:
            return False
        rows = conn.execute("SELECT counts_json FROM etl_runs WHERE status = 'SUCCESS'").fetchall()
        for (counts_json,) in rows:
            try:
                data = json.loads(counts_json)
            except (TypeError, ValueError):
                continue
            if data.get("run_id") == run_id:
                return True
        return False
    finally:
        conn.close()


def _restore_from_manifest(manifest: Dict[str, Any]) -> None:
    """Restore backed-up live files and delete files newly created by a failed run."""
    backup_dir = Path(manifest["backup_dir"])
    for entry in manifest["targets"]:
        live_path = Path(entry["live_path"])
        backup_rel = entry.get("backup_rel")
        if entry["was_absent"]:
            if live_path.exists():
                live_path.unlink()
        else:
            backup_path = backup_dir / backup_rel
            if not backup_path.exists():
                raise PublicationError(f"Missing backup file during rollback: {backup_path}")
            live_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_restore = live_path.with_suffix(live_path.suffix + ".restore.tmp")
            shutil.copy2(backup_path, tmp_restore)
            os.replace(tmp_restore, live_path)


def _cleanup_recovery_artifacts(manifest_path: Path, manifest: Dict[str, Any]) -> None:
    staging_dir = Path(manifest["staging_dir"])
    backup_dir = Path(manifest["backup_dir"])
    if staging_dir.exists():
        shutil.rmtree(staging_dir)
    if backup_dir.exists():
        shutil.rmtree(backup_dir)
    manifest_path.unlink(missing_ok=True)


def recover_unfinished_publication(output_dir: Path, db_path: Path) -> str:
    """Inspect and resolve an unfinished publication manifest under the writer guard.

    Returns 'clean', 'cleaned_committed', or 'rolled_back_uncommitted'.
    Preserves recovery material if restoration itself fails.
    """
    manifest_path = output_dir / MANIFEST_FILENAME
    if not manifest_path.exists():
        return "clean"

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    run_id = manifest["run_id"]

    if _is_run_committed(db_path, run_id):
        logger.info("Found committed manifest for run_id=%s; finishing cleanup.", run_id)
        _cleanup_recovery_artifacts(manifest_path, manifest)
        return "cleaned_committed"

    logger.warning("Found uncommitted manifest for run_id=%s; restoring previous live files.", run_id)
    _restore_from_manifest(manifest)
    _cleanup_recovery_artifacts(manifest_path, manifest)
    return "rolled_back_uncommitted"


def _stage_and_validate_exports(
    staging_dir: Path,
    leads: List[Dict[str, Any]],
    decisions: List[Dict[str, Any]],
    rejects: List[RejectRecord],
    as_of_date: str,
) -> Tuple[List[Tuple[Path, Path]], Dict[str, int]]:
    """Stage all 10 queue CSVs and rejects.csv into staging_dir and validate before publishing."""
    leads_by_id = {r["lead_id"]: r for r in leads}
    grouped: Dict[str, List[Dict[str, Any]]] = defaultdict(list)

    for dec in decisions:
        lead = leads_by_id[dec["lead_id"]]
        grouped[dec["assigned_team"]].append({**lead, **dec})

    staged_queues_dir = staging_dir / "queues"
    staged_queues_dir.mkdir(parents=True, exist_ok=True)

    team_counts: Dict[str, int] = {}
    file_pairs: List[Tuple[Path, Path]] = []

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
        filename = TEAM_FILENAMES[team]
        staged_path = staged_queues_dir / filename
        _write_csv(staged_path, QUEUE_COLUMNS, rows)
        team_counts[team] = len(rows)
        file_pairs.append((staged_path, Path("queues") / filename))

    sorted_rejects = sorted(
        rejects,
        key=lambda r: (r.source_table, r.record_id, r.original_lead_id, r.reject_reason),
    )
    reject_rows = [
        {
            "source_table": r.source_table,
            "record_id": r.record_id,
            "original_lead_id": r.original_lead_id,
            "reject_reason": r.reject_reason,
            "raw_payload": r.raw_payload,
        }
        for r in sorted_rejects
    ]
    staged_rejects = staging_dir / "rejects.csv"
    _write_csv(staged_rejects, REJECT_COLUMNS, reject_rows)
    file_pairs.append((staged_rejects, Path("rejects.csv")))

    # Validate staged outputs before touching live destination
    expected_lead_ids = set(leads_by_id.keys())
    seen_lead_ids: set[str] = set()

    for team in ALL_TEAMS:
        staged_path = staged_queues_dir / TEAM_FILENAMES[team]
        with staged_path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            if tuple(reader.fieldnames or ()) != QUEUE_COLUMNS:
                raise PublicationError(f"Staged queue {staged_path.name} has invalid columns.")
            for row in reader:
                lid = row["lead_id"]
                if lid in seen_lead_ids:
                    raise PublicationError(f"Duplicate lead_id {lid} detected across staged queues.")
                seen_lead_ids.add(lid)
                if not row["routing_reason"].strip():
                    raise PublicationError(f"Missing routing_reason for lead {lid} in {staged_path.name}.")
                if row["as_of_date"] != as_of_date:
                    raise PublicationError(f"Mismatched as_of_date for lead {lid} in {staged_path.name}.")

    if seen_lead_ids != expected_lead_ids:
        raise PublicationError(
            f"Staged queue lead membership mismatch: expected {len(expected_lead_ids)}, got {len(seen_lead_ids)}."
        )

    with staged_rejects.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        if tuple(reader.fieldnames or ()) != REJECT_COLUMNS:
            raise PublicationError("Staged rejects.csv has invalid columns.")
        staged_reject_rows = list(reader)
        if len(staged_reject_rows) != len(rejects):
            raise PublicationError("Staged rejects.csv row count mismatch.")
        for row in staged_reject_rows:
            if not row["reject_reason"].strip():
                raise PublicationError("Staged rejects.csv contains a row without reject_reason.")

    return file_pairs, team_counts


def publish_run(
    output_dir: Path,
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
) -> Dict[str, Any]:
    """Publish warehouse tables and CSV exports consistently under a destination writer guard."""
    schema_sql = schema_path.read_text(encoding="utf-8")

    with destination_lock(output_dir):
        recovery_state = recover_unfinished_publication(output_dir, db_path)

        db_path.parent.mkdir(parents=True, exist_ok=True)
        # Initialize schema outside the publication transaction
        init_conn = sqlite3.connect(db_path)
        try:
            init_conn.execute("PRAGMA foreign_keys = ON;")
            init_conn.executescript(schema_sql)
        finally:
            init_conn.close()

        run_id = uuid.uuid4().hex
        staging_dir = output_dir / f".staging_{run_id}"
        backup_dir = output_dir / f".backup_{run_id}"
        manifest_path = output_dir / MANIFEST_FILENAME
        manifest: Optional[Dict[str, Any]] = None

        conn = sqlite3.connect(db_path, isolation_level=None)
        in_tx = False
        try:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = ON;")
            conn.execute("BEGIN IMMEDIATE")
            in_tx = True

            latest_row = conn.execute(
                "SELECT MAX(as_of_date) AS latest_date FROM fact_lead_lifecycle_snapshots"
            ).fetchone()
            latest_date: Optional[str] = latest_row["latest_date"] if latest_row else None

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

            # Fix C: Guard historical replays before touching live tables or exports
            if latest_date is not None and as_of_date < latest_date:
                if not existing_rows:
                    raise HistoricalReplayError(
                        f"Cannot publish older unpublished date {as_of_date} into live destination "
                        f"(latest published date is {latest_date}). Use a separate --output-dir and "
                        "--db-path for historical reconstruction."
                    )
                existing_keys = sorted(_snapshot_key(dict(r)) for r in existing_rows)
                if existing_keys != incoming_keys:
                    raise SnapshotConflictError(
                        f"Conflicting historical replay for as_of_date={as_of_date}. "
                        "Historical snapshots are immutable."
                    )
                conn.execute("ROLLBACK")
                in_tx = False
                logger.info(
                    "Historical replay for %s matches published snapshot (read-only no-op; live %s queues untouched).",
                    as_of_date,
                    latest_date,
                )
                return {
                    "run_id": run_id,
                    "snapshot_status": "historical_replay_noop",
                    "recovery_state": recovery_state,
                    "live_updated": False,
                    "queue_counts": {},
                    "exported_rejects": 0,
                }

            if existing_rows:
                existing_keys = sorted(_snapshot_key(dict(r)) for r in existing_rows)
                if existing_keys != incoming_keys:
                    raise SnapshotConflictError(
                        f"Conflicting replay detected for as_of_date={as_of_date}. "
                        "Historical snapshots are immutable; use a new effective date or original inputs/rules."
                    )
                snapshot_status = "replayed_noop"
                logger.info("Snapshot for %s already published with identical decisions (no-op).", as_of_date)
            else:
                snapshot_status = "published"

            # Stage and validate all 11 CSV files before modifying live CSVs
            file_pairs, team_counts = _stage_and_validate_exports(
                staging_dir=staging_dir,
                leads=leads,
                decisions=decisions,
                rejects=rejects,
                as_of_date=as_of_date,
            )

            # Apply SQLite updates inside the open transaction (not yet committed)
            conn.execute("DELETE FROM lead_routing")
            conn.execute("DELETE FROM fact_tickets")
            conn.execute("DELETE FROM fact_orders")
            conn.execute("DELETE FROM fact_opportunities")
            conn.execute("DELETE FROM fact_activities")
            conn.execute("DELETE FROM lead_id_map")
            conn.execute("DELETE FROM etl_rejects")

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

            run_record = {
                **counts_summary,
                "run_id": run_id,
                "snapshot_status": snapshot_status,
                "queue_counts": team_counts,
                "exported_rejects": len(rejects),
            }
            conn.execute(
                """
                INSERT INTO etl_runs (as_of_date, rule_version, status, counts_json, executed_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    as_of_date,
                    rule_version,
                    "SUCCESS",
                    json.dumps(run_record, sort_keys=True),
                    datetime.now(timezone.utc).isoformat(),
                ),
            )

            # Back up existing live files and write recovery manifest before replacing any live CSV
            backup_dir.mkdir(parents=True, exist_ok=True)
            manifest_targets: List[Dict[str, Any]] = []
            for staged_path, rel_path in file_pairs:
                live_path = output_dir / rel_path
                live_path.parent.mkdir(parents=True, exist_ok=True)
                if live_path.exists():
                    backup_dest = backup_dir / rel_path
                    backup_dest.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(live_path, backup_dest)
                    manifest_targets.append(
                        {
                            "live_path": str(live_path),
                            "backup_rel": str(rel_path),
                            "was_absent": False,
                        }
                    )
                else:
                    manifest_targets.append(
                        {
                            "live_path": str(live_path),
                            "backup_rel": None,
                            "was_absent": True,
                        }
                    )

            manifest = {
                "run_id": run_id,
                "as_of_date": as_of_date,
                "staging_dir": str(staging_dir),
                "backup_dir": str(backup_dir),
                "targets": manifest_targets,
            }
            _write_json_atomic(manifest_path, manifest)

            # Publish prepared files, then commit SQLite transaction
            for staged_path, rel_path in file_pairs:
                _replace_file(staged_path, output_dir / rel_path)

            _commit_connection(conn)
            in_tx = False

            # Clean up manifest, backups, and staging after successful commit
            _cleanup_recovery_artifacts(manifest_path, manifest)

            for team in ALL_TEAMS:
                logger.info(
                    "Exported queue %-30s -> %-34s (%d rows)",
                    team,
                    TEAM_FILENAMES[team],
                    team_counts[team],
                )
            logger.info("Exported rejects -> %s (%d rows)", output_dir / "rejects.csv", len(rejects))
            logger.info(
                "Published run_id=%s to %s (leads=%d, activities=%d, opps=%d, orders=%d, tickets=%d, rejects=%d, snapshot=%s)",
                run_id,
                db_path,
                len(leads),
                len(activities),
                len(opportunities),
                len(orders),
                len(tickets),
                len(rejects),
                snapshot_status,
            )

            return {
                "run_id": run_id,
                "snapshot_status": snapshot_status,
                "recovery_state": recovery_state,
                "live_updated": True,
                "queue_counts": team_counts,
                "exported_rejects": len(rejects),
            }

        except Exception:
            if in_tx:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    logger.exception("SQLite rollback failed during error handling.")
            if manifest is not None:
                try:
                    _restore_from_manifest(manifest)
                    _cleanup_recovery_artifacts(manifest_path, manifest)
                except Exception:
                    logger.exception(
                        "Failed to restore previous files; recovery manifest preserved at %s",
                        manifest_path,
                    )
            else:
                if staging_dir.exists():
                    shutil.rmtree(staging_dir, ignore_errors=True)
                if backup_dir.exists():
                    shutil.rmtree(backup_dir, ignore_errors=True)
            raise
        finally:
            conn.close()
