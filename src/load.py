"""Transactional SQLite warehouse publisher, OS-level writer lock, commit-safe recovery, and CSV exporters."""

from __future__ import annotations

import csv
import json
import logging
import os
import shutil
import sqlite3
import sys
import uuid
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

from src.dedupe import RejectRecord
from src.routing import ALL_TEAMS, PRIORITY_ORDER, TEAM_FILENAMES

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

logger = logging.getLogger(__name__)


class SnapshotConflictError(RuntimeError):
    """Raised when a replay for an already-published as_of_date conflicts with stored decisions."""


class HistoricalReplayError(RuntimeError):
    """Raised when attempting to run an unpublished older date against a live destination."""


class ConcurrentWriterError(RuntimeError):
    """Raised when another live writer currently holds the OS destination lock."""


class PublicationError(RuntimeError):
    """Raised when staged validation, file publication, or recovery fails or cannot be verified."""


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
KNOWN_EXPORT_REL_PATHS = frozenset(
    {f"queues/{fname}" for fname in TEAM_FILENAMES.values()} | {"rejects.csv"}
)


def _replace_file(src: Path, dst: Path) -> None:
    """Indirection point for atomic file replacement (monkeypatch-friendly for failure tests)."""
    os.replace(src, dst)


def _commit_connection(conn: sqlite3.Connection) -> None:
    """Indirection point for SQLite commit (monkeypatch-friendly for failure tests)."""
    conn.commit()


def _remove_path(path: Path) -> None:
    """Indirection point for resumable cleanup (monkeypatch-friendly for cleanup failure tests)."""
    if path.is_dir():
        shutil.rmtree(path)
    else:
        path.unlink(missing_ok=True)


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
    """Serialize writers sharing output_dir using a non-blocking OS-level handle lock.

    A leftover lock file on disk never blocks recovery or retries once the previous
    process exits, because the OS automatically releases the handle lock. The lock
    file path is kept stable (not unlinked on exit) to prevent competing processes
    from locking different inodes simultaneously.
    """
    resolved_out = output_dir.resolve()
    resolved_out.mkdir(parents=True, exist_ok=True)
    lock_path = resolved_out / LOCK_FILENAME
    fh = lock_path.open("a+b")
    locked = False
    try:
        # Ensure at least 1 byte exists for Windows byte-range locking on offset 0
        fh.seek(0, os.SEEK_END)
        if fh.tell() == 0:
            fh.write(b"\n")
            fh.flush()
        fh.seek(0)

        try:
            if sys.platform == "win32":
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            locked = True
        except OSError as exc:
            raise ConcurrentWriterError(
                f"Destination {output_dir} is currently locked by another live writer ({lock_path})."
            ) from exc

        yield lock_path
    finally:
        if locked:
            try:
                fh.seek(0)
                if sys.platform == "win32":
                    msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            except OSError:
                logger.warning("Failed to explicitly unlock %s; closing handle.", lock_path)
        fh.close()


def _verify_run_commit_state(db_path: Path, run_id: str) -> str:
    """Verify durable commit outcome for run_id using a read-only existing-file connection.

    Whenever a recovery manifest exists, schema initialization has already created
    the database and its etl_runs audit table. Therefore a missing database file or
    missing etl_runs table during pending recovery is treated as 'unverifiable' so
    committed CSVs and recovery evidence are never rolled back blindly.

    Returns:
      - 'committed'    : run_id is durably recorded with status='SUCCESS' in etl_runs
      - 'uncommitted'  : existing database & etl_runs are readable and run_id is absent
      - 'unverifiable' : database is missing, lacks etl_runs, or cannot be queried safely
    """
    resolved_db = db_path.resolve()
    if not resolved_db.is_file():
        logger.error(
            "Database %s is missing while verifying commit state for run_id=%s.",
            resolved_db,
            run_id,
        )
        return "unverifiable"

    conn: Optional[sqlite3.Connection] = None
    try:
        ro_uri = f"{resolved_db.as_uri()}?mode=ro"
        conn = sqlite3.connect(ro_uri, uri=True)
        table_exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='etl_runs'"
        ).fetchone()
        if not table_exists:
            logger.error(
                "Audit table etl_runs is missing in %s while verifying run_id=%s.",
                resolved_db,
                run_id,
            )
            return "unverifiable"
        rows = conn.execute("SELECT counts_json FROM etl_runs WHERE status = 'SUCCESS'").fetchall()
        for (counts_json,) in rows:
            try:
                data = json.loads(counts_json)
            except (TypeError, ValueError):
                continue
            if data.get("run_id") == run_id:
                return "committed"
        return "uncommitted"
    except sqlite3.Error as exc:
        logger.error(
            "Unable to verify commit state for run_id=%s in %s: %s", run_id, resolved_db, exc
        )
        return "unverifiable"
    finally:
        if conn is not None:
            conn.close()


def _restore_from_manifest(manifest: Dict[str, Any]) -> None:
    """Restore backed-up live files and remove only files newly introduced by a failed run."""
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
    """Idempotently remove staging, backup, and manifest artifacts (safe to resume)."""
    staging_dir = Path(manifest["staging_dir"])
    backup_dir = Path(manifest["backup_dir"])
    if staging_dir.exists():
        _remove_path(staging_dir)
    if backup_dir.exists():
        _remove_path(backup_dir)
    if manifest_path.exists():
        _remove_path(manifest_path)


def _validate_manifest_destination(
    manifest: Dict[str, Any], output_dir: Path, db_path: Path
) -> Tuple[Dict[str, Any], Path]:
    """Validate destination ownership and normalize manifest paths (including legacy manifests).

    Never guesses relative paths from the caller's current working directory; legacy
    relative paths are reconstructed strictly from the recorded absolute output_dir,
    run_id, and known export filenames, ensuring every target stays inside output_dir.
    """
    resolved_out = output_dir.resolve()
    resolved_db = db_path.resolve()
    run_id = str(manifest.get("run_id", "")).strip()
    if not run_id:
        raise PublicationError("Invalid recovery manifest: missing run_id.")

    recorded_out = manifest.get("output_dir")
    if recorded_out is not None:
        rec_out_path = Path(recorded_out)
        if not rec_out_path.is_absolute() or rec_out_path.resolve() != resolved_out:
            raise PublicationError(
                f"Ambiguous recovery manifest for run_id={run_id}: "
                f"recorded output_dir={recorded_out} does not match current output_dir={resolved_out}. "
                "Recovery material has been preserved."
            )

    recorded_db = manifest.get("db_path")
    if recorded_db is not None:
        rec_db_path = Path(recorded_db)
        if not rec_db_path.is_absolute() or rec_db_path.resolve() != resolved_db:
            raise PublicationError(
                f"Ambiguous recovery manifest for run_id={run_id}: "
                f"recorded db_path={recorded_db} does not match current db_path={resolved_db}. "
                "Retry with the recorded --db-path so commit status can be verified safely."
            )

    def _resolve_work_subdir(raw_val: Any, expected_prefix: str) -> Path:
        raw_str = str(raw_val or "").strip()
        if not raw_str:
            raise PublicationError(
                f"Recovery manifest for run_id={run_id} missing {expected_prefix} path."
            )
        p = Path(raw_str)
        if p.is_absolute():
            norm = p.resolve()
        else:
            if recorded_out is None or ".." in p.parts or not p.name.startswith(expected_prefix):
                raise PublicationError(
                    f"Ambiguous relative {expected_prefix} path '{raw_str}' in manifest for run_id={run_id}; "
                    "preserving recovery material."
                )
            norm = (resolved_out / p.name).resolve()
        if not norm.is_relative_to(resolved_out) or norm == resolved_out:
            raise PublicationError(
                f"Recovery manifest path '{norm}' escapes output_dir '{resolved_out}' for run_id={run_id}."
            )
        return norm

    norm_staging = _resolve_work_subdir(manifest.get("staging_dir"), ".staging_")
    norm_backup = _resolve_work_subdir(manifest.get("backup_dir"), ".backup_")

    norm_targets: List[Dict[str, Any]] = []
    for entry in manifest.get("targets", []):
        was_absent = bool(entry.get("was_absent", False))
        raw_backup_rel = entry.get("backup_rel")
        norm_rel: Optional[str] = None
        if raw_backup_rel is not None:
            rel_posix = str(raw_backup_rel).replace("\\", "/").strip("/")
            if rel_posix not in KNOWN_EXPORT_REL_PATHS:
                raise PublicationError(
                    f"Invalid backup_rel '{raw_backup_rel}' in manifest for run_id={run_id}."
                )
            candidate_backup = (norm_backup / rel_posix).resolve()
            if not candidate_backup.is_relative_to(norm_backup):
                raise PublicationError(f"Backup path escapes backup root for run_id={run_id}.")
            norm_rel = rel_posix

        raw_live_str = str(entry.get("live_path", "")).strip()
        raw_live = Path(raw_live_str)
        if not raw_live_str:
            raise PublicationError(f"Empty live_path in recovery manifest for run_id={run_id}.")

        if raw_live.is_absolute():
            norm_live = raw_live.resolve()
            if not norm_live.is_relative_to(resolved_out):
                raise PublicationError(
                    f"Target live_path '{norm_live}' escapes output_dir '{resolved_out}' for run_id={run_id}."
                )
            live_rel = norm_live.relative_to(resolved_out).as_posix()
            if live_rel not in KNOWN_EXPORT_REL_PATHS:
                raise PublicationError(
                    f"Unexpected target '{live_rel}' in recovery manifest for run_id={run_id}."
                )
        else:
            live_posix = raw_live_str.replace("\\", "/")
            if recorded_out is None or ".." in Path(live_posix).parts:
                raise PublicationError(
                    f"Ambiguous legacy target '{raw_live_str}' in manifest for run_id={run_id}; "
                    "preserving recovery material."
                )
            matches = [
                known
                for known in KNOWN_EXPORT_REL_PATHS
                if live_posix == known or live_posix.endswith("/" + known)
            ]
            if len(matches) != 1:
                raise PublicationError(
                    f"Cannot uniquely reconstruct legacy target '{raw_live_str}' for run_id={run_id}."
                )
            matched_rel = matches[0]
            if norm_rel is not None and norm_rel != matched_rel:
                raise PublicationError(
                    f"Mismatched live_path '{raw_live_str}' and backup_rel '{norm_rel}' for run_id={run_id}."
                )
            norm_live = (resolved_out / matched_rel).resolve()

        if not was_absent and norm_rel is None:
            raise PublicationError(
                f"Missing backup_rel for existing target '{norm_live}' in run_id={run_id}."
            )

        norm_targets.append(
            {
                "live_path": str(norm_live),
                "backup_rel": norm_rel,
                "was_absent": was_absent,
            }
        )

    normalized_manifest = {
        **manifest,
        "run_id": run_id,
        "output_dir": str(resolved_out),
        "db_path": str(resolved_db),
        "staging_dir": str(norm_staging),
        "backup_dir": str(norm_backup),
        "targets": norm_targets,
    }
    return normalized_manifest, resolved_db


def recover_unfinished_publication(output_dir: Path, db_path: Path) -> str:
    """Inspect and resolve an unfinished publication manifest under the writer guard.

    Returns 'clean', 'cleaned_committed', or 'rolled_back_uncommitted'.
    Raises PublicationError and preserves recovery material if destination is ambiguous
    or commit outcome cannot be verified.
    """
    resolved_out = output_dir.resolve()
    resolved_db = db_path.resolve()
    manifest_path = resolved_out / MANIFEST_FILENAME
    if not manifest_path.exists():
        return "clean"

    try:
        raw_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        run_id = str(raw_manifest["run_id"])
    except Exception as exc:
        raise PublicationError(
            f"Unreadable recovery manifest at {manifest_path}; preserving evidence for operator inspection."
        ) from exc

    manifest, target_db = _validate_manifest_destination(raw_manifest, resolved_out, resolved_db)
    commit_state = _verify_run_commit_state(target_db, run_id)

    if commit_state == "unverifiable":
        raise PublicationError(
            f"Cannot verify durable commit state for run_id={run_id}: expected readable warehouse "
            f"with etl_runs table at {target_db.resolve()}. Live files and recovery manifest have "
            "been preserved; restore access to the recorded database and retry."
        )

    if commit_state == "committed":
        logger.info("Found committed manifest for run_id=%s; finishing cleanup.", run_id)
        _cleanup_recovery_artifacts(manifest_path, manifest)
        return "cleaned_committed"

    logger.warning(
        "Found uncommitted manifest for run_id=%s; restoring previous live files.", run_id
    )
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
                    raise PublicationError(
                        f"Duplicate lead_id {lid} detected across staged queues."
                    )
                seen_lead_ids.add(lid)
                if not row["routing_reason"].strip():
                    raise PublicationError(
                        f"Missing routing_reason for lead {lid} in {staged_path.name}."
                    )
                if row["as_of_date"] != as_of_date:
                    raise PublicationError(
                        f"Mismatched as_of_date for lead {lid} in {staged_path.name}."
                    )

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
    """Publish warehouse tables and CSV exports consistently under an OS writer lock.

    Pre-commit publication and post-commit cleanup are strictly isolated:
    once SQLite commits run_id, published CSVs are never rolled back.
    """
    output_dir = output_dir.resolve()
    db_path = db_path.resolve()
    schema_sql = schema_path.resolve().read_text(encoding="utf-8")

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
        snapshot_status = "published"
        team_counts: Dict[str, int] = {}
        commit_confirmed = False
        cleanup_warning: Optional[str] = None

        # Phase 1: Pre-commit staging, SQLite write, live CSV replacement, and SQLite commit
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

            # Guard historical replays before touching live tables or exports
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
                    "cleanup_warning": None,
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
                logger.info(
                    "Snapshot for %s already published with identical decisions (no-op).",
                    as_of_date,
                )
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
                    (
                        r.source_table,
                        r.record_id,
                        r.original_lead_id,
                        r.reject_reason,
                        r.raw_payload,
                    )
                    for r in sorted(
                        rejects,
                        key=lambda x: (
                            x.source_table,
                            x.record_id,
                            x.original_lead_id,
                            x.reject_reason,
                        ),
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
                live_path = (output_dir / rel_path).resolve()
                live_path.parent.mkdir(parents=True, exist_ok=True)
                rel_posix = rel_path.as_posix()
                if live_path.exists():
                    backup_dest = (backup_dir / rel_path).resolve()
                    backup_dest.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(live_path, backup_dest)
                    manifest_targets.append(
                        {
                            "live_path": str(live_path),
                            "backup_rel": rel_posix,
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
                "output_dir": str(output_dir.resolve()),
                "db_path": str(db_path.resolve()),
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
            commit_confirmed = True

        except Exception as exc:
            if in_tx:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    logger.exception("SQLite rollback failed during error handling.")
                in_tx = False
            conn.close()
            conn = None

            if manifest is not None:
                # Resolve commit boundary using a fresh connection before deciding file action
                durable_state = _verify_run_commit_state(db_path, run_id)
                if durable_state == "committed":
                    commit_confirmed = True
                    cleanup_warning = (
                        f"Commit succeeded for run_id={run_id} despite post-commit exception ({exc}); "
                        "published files retained and cleanup will resume if needed."
                    )
                    logger.warning(cleanup_warning)
                elif durable_state == "unverifiable":
                    raise PublicationError(
                        f"Publication error for run_id={run_id} and durable commit state in {db_path} "
                        f"could not be verified ({exc}). Live files and recovery manifest at {manifest_path} "
                        "have been preserved; inspect the database before retrying."
                    ) from exc
                else:
                    try:
                        _restore_from_manifest(manifest)
                        _cleanup_recovery_artifacts(manifest_path, manifest)
                    except Exception:
                        logger.exception(
                            "Failed to restore previous files; recovery manifest preserved at %s",
                            manifest_path,
                        )
                    raise
            else:
                if staging_dir.exists():
                    shutil.rmtree(staging_dir, ignore_errors=True)
                if backup_dir.exists():
                    shutil.rmtree(backup_dir, ignore_errors=True)
                raise
        finally:
            if conn is not None:
                conn.close()

        # Phase 2: Post-commit cleanup (isolated so cleanup failures NEVER roll back committed outputs)
        if commit_confirmed and manifest is not None:
            try:
                _cleanup_recovery_artifacts(manifest_path, manifest)
            except Exception as cleanup_exc:
                cleanup_warning = (
                    f"Committed run_id={run_id} succeeded, but cleanup encountered an error "
                    f"({type(cleanup_exc).__name__}: {cleanup_exc}). Published files were kept; "
                    "cleanup will resume automatically on the next invocation."
                )
                logger.warning(cleanup_warning)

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
            "cleanup_warning": cleanup_warning,
            "queue_counts": team_counts,
            "exported_rejects": len(rejects),
        }
