"""Identity resolution, lead deduplication, child FK remapping, and quarantine."""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from typing import Any, Dict, List, Set, Tuple

from src.clean import (
    clean_activity_type,
    clean_amount,
    clean_company_size,
    clean_country,
    clean_email,
    clean_lead_status,
    clean_name,
    clean_opp_stage,
    clean_phone,
    clean_text,
    clean_ticket_severity,
    clean_ticket_status,
    parse_date,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RejectRecord:
    source_table: str
    record_id: str
    original_lead_id: str
    reject_reason: str
    raw_payload: str


@dataclass(frozen=True)
class TableStats:
    input_count: int
    accepted_count: int
    merged_count: int
    rejected_count: int

    def as_dict(self) -> Dict[str, int]:
        return {
            "input": self.input_count,
            "accepted": self.accepted_count,
            "merged": self.merged_count,
            "rejected": self.rejected_count,
        }


def _to_json(row: Dict[str, str]) -> str:
    return json.dumps(row, sort_keys=True, ensure_ascii=False)


def clean_and_dedupe_leads(
    raw_leads: List[Dict[str, str]],
    as_of_date: date,
) -> Tuple[
    List[Dict[str, Any]], Dict[str, str], List[Dict[str, str]], List[RejectRecord], TableStats
]:
    """Clean leads, quarantine invalid rows, and deduplicate by normalized email.

    Deduplication rule:
    - Keep the record with the earliest valid created_date (ties broken by smallest lead_id).
    - Backfill only missing/Unknown attributes from later duplicate records.
    - Record every duplicate -> surviving lead_id mapping for child remapping.
    """
    valid_candidates: List[Dict[str, Any]] = []
    rejects: List[RejectRecord] = []
    seen_lead_ids: Set[str] = set()

    for row in raw_leads:
        lead_id = (row.get("lead_id") or "").strip()
        if not lead_id:
            rejects.append(RejectRecord("leads", "", "", "missing_lead_id", _to_json(row)))
            continue
        if lead_id in seen_lead_ids:
            rejects.append(
                RejectRecord("leads", lead_id, lead_id, "duplicate_lead_id", _to_json(row))
            )
            continue
        seen_lead_ids.add(lead_id)

        email, email_err = clean_email(row.get("email"))
        if email_err or email is None:
            rejects.append(
                RejectRecord("leads", lead_id, lead_id, email_err or "invalid_email", _to_json(row))
            )
            continue

        created_dt = parse_date(row.get("created_date"))
        if created_dt is None:
            rejects.append(
                RejectRecord("leads", lead_id, lead_id, "invalid_created_date", _to_json(row))
            )
            continue
        if created_dt > as_of_date:
            rejects.append(
                RejectRecord("leads", lead_id, lead_id, "future_created_date", _to_json(row))
            )
            continue

        status = clean_lead_status(row.get("lead_status"))
        if status is None:
            rejects.append(
                RejectRecord("leads", lead_id, lead_id, "invalid_lead_status", _to_json(row))
            )
            continue

        valid_candidates.append(
            {
                "lead_id": lead_id,
                "first_name": clean_name(row.get("first_name")),
                "last_name": clean_name(row.get("last_name")),
                "email": email,
                "phone": clean_phone(row.get("phone")),
                "company": clean_text(row.get("company")),
                "company_size": clean_company_size(row.get("company_size")),
                "industry": clean_text(row.get("industry")),
                "country": clean_country(row.get("country")),
                "source": clean_text(row.get("source")) or "Unknown",
                "lead_status": status,
                "created_date": created_dt.isoformat(),
                "owner": clean_text(row.get("owner")),
            }
        )

    grouped: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for rec in valid_candidates:
        grouped[rec["email"]].append(rec)

    surviving_leads: List[Dict[str, Any]] = []
    id_map: Dict[str, str] = {}
    merge_records: List[Dict[str, str]] = []

    backfill_fields = (
        "first_name",
        "last_name",
        "phone",
        "company",
        "company_size",
        "industry",
        "owner",
    )

    for email, group in sorted(grouped.items()):
        group.sort(key=lambda r: (r["created_date"], r["lead_id"]))
        survivor = dict(group[0])
        for dup in group[1:]:
            for field in backfill_fields:
                if survivor[field] in (None, "") and dup[field] not in (None, ""):
                    survivor[field] = dup[field]
            if survivor["country"] == "Unknown" and dup["country"] != "Unknown":
                survivor["country"] = dup["country"]
            if survivor["source"] == "Unknown" and dup["source"] != "Unknown":
                survivor["source"] = dup["source"]

            id_map[dup["lead_id"]] = survivor["lead_id"]
            merge_records.append(
                {
                    "original_lead_id": dup["lead_id"],
                    "surviving_lead_id": survivor["lead_id"],
                    "merge_reason": f"duplicate_email:{email}",
                }
            )
        surviving_leads.append(survivor)

    surviving_leads.sort(key=lambda r: r["lead_id"])
    merge_records.sort(key=lambda r: r["original_lead_id"])

    stats = TableStats(
        input_count=len(raw_leads),
        accepted_count=len(surviving_leads),
        merged_count=len(merge_records),
        rejected_count=len(rejects),
    )
    logger.info(
        "Leads          : input=%d accepted=%d merged=%d rejected=%d",
        stats.input_count,
        stats.accepted_count,
        stats.merged_count,
        stats.rejected_count,
    )
    return surviving_leads, id_map, merge_records, rejects, stats


def clean_and_remap_activities(
    raw_activities: List[Dict[str, str]],
    valid_lead_ids: Set[str],
    id_map: Dict[str, str],
    as_of_date: date,
) -> Tuple[List[Dict[str, Any]], List[RejectRecord], TableStats]:
    """Clean activities, deduplicate activity_id, remap lead_id, and quarantine invalid rows."""
    cleaned: List[Dict[str, Any]] = []
    rejects: List[RejectRecord] = []
    seen_ids: Set[str] = set()

    for row in raw_activities:
        act_id = (row.get("activity_id") or "").strip()
        orig_lid = (row.get("lead_id") or "").strip()

        if not act_id:
            rejects.append(
                RejectRecord("activities", "", orig_lid, "missing_activity_id", _to_json(row))
            )
            continue
        if act_id in seen_ids:
            rejects.append(
                RejectRecord("activities", act_id, orig_lid, "duplicate_activity_id", _to_json(row))
            )
            continue
        seen_ids.add(act_id)

        act_type = clean_activity_type(row.get("activity_type"))
        if act_type is None:
            rejects.append(
                RejectRecord("activities", act_id, orig_lid, "invalid_activity_type", _to_json(row))
            )
            continue

        act_dt = parse_date(row.get("activity_date"))
        if act_dt is None:
            rejects.append(
                RejectRecord("activities", act_id, orig_lid, "invalid_activity_date", _to_json(row))
            )
            continue
        if act_dt > as_of_date:
            rejects.append(
                RejectRecord("activities", act_id, orig_lid, "future_activity_date", _to_json(row))
            )
            continue

        resolved_lid = id_map.get(orig_lid, orig_lid)
        if resolved_lid not in valid_lead_ids:
            rejects.append(
                RejectRecord(
                    "activities", act_id, orig_lid, "orphan_or_rejected_lead_id", _to_json(row)
                )
            )
            continue

        cleaned.append(
            {
                "activity_id": act_id,
                "lead_id": resolved_lid,
                "activity_type": act_type,
                "activity_date": act_dt.isoformat(),
            }
        )

    cleaned.sort(key=lambda r: r["activity_id"])
    stats = TableStats(len(raw_activities), len(cleaned), 0, len(rejects))
    logger.info(
        "Activities     : input=%d accepted=%d merged=0 rejected=%d",
        stats.input_count,
        stats.accepted_count,
        stats.rejected_count,
    )
    return cleaned, rejects, stats


def clean_and_remap_opportunities(
    raw_opps: List[Dict[str, str]],
    valid_lead_ids: Set[str],
    id_map: Dict[str, str],
) -> Tuple[List[Dict[str, Any]], List[RejectRecord], TableStats]:
    """Clean opportunities, remap lead_id, and quarantine invalid or orphan rows."""
    cleaned: List[Dict[str, Any]] = []
    rejects: List[RejectRecord] = []
    seen_ids: Set[str] = set()

    for row in raw_opps:
        opp_id = (row.get("opp_id") or "").strip()
        orig_lid = (row.get("lead_id") or "").strip()

        if not opp_id:
            rejects.append(
                RejectRecord("opportunities", "", orig_lid, "missing_opp_id", _to_json(row))
            )
            continue
        if opp_id in seen_ids:
            rejects.append(
                RejectRecord("opportunities", opp_id, orig_lid, "duplicate_opp_id", _to_json(row))
            )
            continue
        seen_ids.add(opp_id)

        stage = clean_opp_stage(row.get("stage"))
        if stage is None:
            rejects.append(
                RejectRecord("opportunities", opp_id, orig_lid, "invalid_stage", _to_json(row))
            )
            continue

        amount = clean_amount(row.get("amount"))
        if amount is None:
            rejects.append(
                RejectRecord("opportunities", opp_id, orig_lid, "invalid_amount", _to_json(row))
            )
            continue

        close_dt = parse_date(row.get("close_date"))
        if close_dt is None:
            rejects.append(
                RejectRecord("opportunities", opp_id, orig_lid, "invalid_close_date", _to_json(row))
            )
            continue

        resolved_lid = id_map.get(orig_lid, orig_lid)
        if resolved_lid not in valid_lead_ids:
            rejects.append(
                RejectRecord(
                    "opportunities", opp_id, orig_lid, "orphan_or_rejected_lead_id", _to_json(row)
                )
            )
            continue

        cleaned.append(
            {
                "opp_id": opp_id,
                "lead_id": resolved_lid,
                "stage": stage,
                "amount": amount,
                "close_date": close_dt.isoformat(),
            }
        )

    cleaned.sort(key=lambda r: r["opp_id"])
    stats = TableStats(len(raw_opps), len(cleaned), 0, len(rejects))
    logger.info(
        "Opportunities  : input=%d accepted=%d merged=0 rejected=%d",
        stats.input_count,
        stats.accepted_count,
        stats.rejected_count,
    )
    return cleaned, rejects, stats


def clean_and_remap_orders(
    raw_orders: List[Dict[str, str]],
    valid_lead_ids: Set[str],
    id_map: Dict[str, str],
    as_of_date: date,
) -> Tuple[List[Dict[str, Any]], List[RejectRecord], TableStats]:
    """Clean orders, remap lead_id, and quarantine invalid or orphan rows."""
    cleaned: List[Dict[str, Any]] = []
    rejects: List[RejectRecord] = []
    seen_ids: Set[str] = set()

    for row in raw_orders:
        order_id = (row.get("order_id") or "").strip()
        orig_lid = (row.get("lead_id") or "").strip()

        if not order_id:
            rejects.append(RejectRecord("orders", "", orig_lid, "missing_order_id", _to_json(row)))
            continue
        if order_id in seen_ids:
            rejects.append(
                RejectRecord("orders", order_id, orig_lid, "duplicate_order_id", _to_json(row))
            )
            continue
        seen_ids.add(order_id)

        order_dt = parse_date(row.get("order_date"))
        if order_dt is None:
            rejects.append(
                RejectRecord("orders", order_id, orig_lid, "invalid_order_date", _to_json(row))
            )
            continue
        if order_dt > as_of_date:
            rejects.append(
                RejectRecord("orders", order_id, orig_lid, "future_order_date", _to_json(row))
            )
            continue

        end_dt = parse_date(row.get("contract_end_date"))
        if end_dt is None:
            rejects.append(
                RejectRecord(
                    "orders", order_id, orig_lid, "invalid_contract_end_date", _to_json(row)
                )
            )
            continue
        if end_dt < order_dt:
            rejects.append(
                RejectRecord(
                    "orders", order_id, orig_lid, "contract_end_before_order_date", _to_json(row)
                )
            )
            continue

        amount = clean_amount(row.get("amount"))
        if amount is None:
            rejects.append(
                RejectRecord("orders", order_id, orig_lid, "invalid_amount", _to_json(row))
            )
            continue

        resolved_lid = id_map.get(orig_lid, orig_lid)
        if resolved_lid not in valid_lead_ids:
            rejects.append(
                RejectRecord(
                    "orders", order_id, orig_lid, "orphan_or_rejected_lead_id", _to_json(row)
                )
            )
            continue

        cleaned.append(
            {
                "order_id": order_id,
                "lead_id": resolved_lid,
                "order_date": order_dt.isoformat(),
                "amount": amount,
                "contract_end_date": end_dt.isoformat(),
            }
        )

    cleaned.sort(key=lambda r: r["order_id"])
    stats = TableStats(len(raw_orders), len(cleaned), 0, len(rejects))
    logger.info(
        "Orders         : input=%d accepted=%d merged=0 rejected=%d",
        stats.input_count,
        stats.accepted_count,
        stats.rejected_count,
    )
    return cleaned, rejects, stats


def clean_and_remap_tickets(
    raw_tickets: List[Dict[str, str]],
    valid_lead_ids: Set[str],
    id_map: Dict[str, str],
    as_of_date: date,
) -> Tuple[List[Dict[str, Any]], List[RejectRecord], TableStats]:
    """Clean support tickets, remap lead_id, and quarantine invalid or orphan rows."""
    cleaned: List[Dict[str, Any]] = []
    rejects: List[RejectRecord] = []
    seen_ids: Set[str] = set()

    for row in raw_tickets:
        ticket_id = (row.get("ticket_id") or "").strip()
        orig_lid = (row.get("lead_id") or "").strip()

        if not ticket_id:
            rejects.append(
                RejectRecord("tickets", "", orig_lid, "missing_ticket_id", _to_json(row))
            )
            continue
        if ticket_id in seen_ids:
            rejects.append(
                RejectRecord("tickets", ticket_id, orig_lid, "duplicate_ticket_id", _to_json(row))
            )
            continue
        seen_ids.add(ticket_id)

        opened_dt = parse_date(row.get("opened_date"))
        if opened_dt is None:
            rejects.append(
                RejectRecord("tickets", ticket_id, orig_lid, "invalid_opened_date", _to_json(row))
            )
            continue
        if opened_dt > as_of_date:
            rejects.append(
                RejectRecord("tickets", ticket_id, orig_lid, "future_opened_date", _to_json(row))
            )
            continue

        status = clean_ticket_status(row.get("status"))
        if status is None:
            rejects.append(
                RejectRecord("tickets", ticket_id, orig_lid, "invalid_ticket_status", _to_json(row))
            )
            continue

        severity = clean_ticket_severity(row.get("severity"))
        if severity is None:
            rejects.append(
                RejectRecord(
                    "tickets", ticket_id, orig_lid, "invalid_ticket_severity", _to_json(row)
                )
            )
            continue

        resolved_lid = id_map.get(orig_lid, orig_lid)
        if resolved_lid not in valid_lead_ids:
            rejects.append(
                RejectRecord(
                    "tickets", ticket_id, orig_lid, "orphan_or_rejected_lead_id", _to_json(row)
                )
            )
            continue

        cleaned.append(
            {
                "ticket_id": ticket_id,
                "lead_id": resolved_lid,
                "opened_date": opened_dt.isoformat(),
                "status": status,
                "severity": severity,
            }
        )

    cleaned.sort(key=lambda r: r["ticket_id"])
    stats = TableStats(len(raw_tickets), len(cleaned), 0, len(rejects))
    logger.info(
        "Tickets        : input=%d accepted=%d merged=0 rejected=%d",
        stats.input_count,
        stats.accepted_count,
        stats.rejected_count,
    )
    return cleaned, rejects, stats
