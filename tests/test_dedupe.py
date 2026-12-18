"""Unit tests for lead deduplication, FK remapping, and quarantine logic."""

from datetime import date

from src.dedupe import (
    clean_and_dedupe_leads,
    clean_and_remap_activities,
    clean_and_remap_orders,
    clean_and_remap_tickets,
)

AS_OF = date(2026, 11, 16)


def _lead(lead_id, email, created_date, **overrides):
    base = {
        "lead_id": lead_id,
        "first_name": "Jane",
        "last_name": "Doe",
        "email": email,
        "phone": "(555) 123-4567",
        "company": "Acme Corp",
        "company_size": "150",
        "industry": "SaaS",
        "country": "USA",
        "source": "Website",
        "lead_status": "New",
        "created_date": created_date,
        "owner": "a.rao",
    }
    base.update(overrides)
    return base


def test_dedupe_keeps_earliest_date_and_backfills_missing_fields():
    raw = [
        _lead("L0050", "jane@acme.com", "2026-06-01", phone="", company_size="", owner=""),
        _lead(
            "L9001",
            " JANE@ACME.COM ",
            "2026-11-10",
            phone="+1 555-999-8888",
            company_size="650",
            owner="m.chen",
        ),
    ]
    leads, id_map, merges, rejects, stats = clean_and_dedupe_leads(raw, AS_OF)

    assert len(leads) == 1
    assert leads[0]["lead_id"] == "L0050"
    assert leads[0]["phone"] == "+1 555-999-8888"
    assert leads[0]["company_size"] == 650
    assert leads[0]["owner"] == "m.chen"
    assert id_map == {"L9001": "L0050"}
    assert len(merges) == 1
    assert rejects == []
    assert stats.input_count == 2 and stats.accepted_count == 1 and stats.merged_count == 1


def test_dedupe_breaks_date_tie_by_smallest_lead_id():
    raw = [
        _lead("L0200", "tie@acme.com", "2026-05-01"),
        _lead("L0010", "tie@acme.com", "2026-05-01"),
    ]
    leads, id_map, _, _, _ = clean_and_dedupe_leads(raw, AS_OF)
    assert leads[0]["lead_id"] == "L0010"
    assert id_map == {"L0200": "L0010"}


def test_child_remapping_and_quarantine():
    raw_leads = [
        _lead("L0001", "ok@acme.com", "2026-01-01"),
        _lead("L9000", "ok@acme.com", "2026-10-01"),
        _lead("L8000", "", "2026-01-01"),
    ]
    leads, id_map, _, lead_rejects, _ = clean_and_dedupe_leads(raw_leads, AS_OF)
    valid_ids = {r["lead_id"] for r in leads}
    assert len(lead_rejects) == 1
    assert lead_rejects[0].reject_reason == "missing_email"

    raw_acts = [
        {
            "activity_id": "A1",
            "lead_id": "L9000",
            "activity_type": "demo_request",
            "activity_date": "2026-11-01",
        },
        {
            "activity_id": "A1",
            "lead_id": "L9000",
            "activity_type": "demo_request",
            "activity_date": "2026-11-01",
        },
        {
            "activity_id": "A2",
            "lead_id": "L0001",
            "activity_type": "web_visit",
            "activity_date": "2026-12-01",
        },
        {
            "activity_id": "A3",
            "lead_id": "L8000",
            "activity_type": "web_visit",
            "activity_date": "2026-10-01",
        },
        {
            "activity_id": "A4",
            "lead_id": "L7777",
            "activity_type": "web_visit",
            "activity_date": "2026-10-01",
        },
    ]
    acts, act_rejects, _ = clean_and_remap_activities(raw_acts, valid_ids, id_map, AS_OF)
    assert len(acts) == 1
    assert acts[0]["lead_id"] == "L0001"
    reasons = sorted(r.reject_reason for r in act_rejects)
    assert reasons == [
        "duplicate_activity_id",
        "future_activity_date",
        "orphan_or_rejected_lead_id",
        "orphan_or_rejected_lead_id",
    ]

    raw_orders = [
        {
            "order_id": "O1",
            "lead_id": "L9000",
            "order_date": "2026-10-01",
            "amount": "$50,000",
            "contract_end_date": "2027-10-01",
        },
        {
            "order_id": "O2",
            "lead_id": "L7777",
            "order_date": "2026-10-01",
            "amount": "5000",
            "contract_end_date": "2027-10-01",
        },
    ]
    orders, ord_rejects, _ = clean_and_remap_orders(raw_orders, valid_ids, id_map, AS_OF)
    assert len(orders) == 1 and orders[0]["lead_id"] == "L0001" and orders[0]["amount"] == 50000.0
    assert len(ord_rejects) == 1 and ord_rejects[0].reject_reason == "orphan_or_rejected_lead_id"

    raw_tickets = [
        {
            "ticket_id": "T1",
            "lead_id": "L7777",
            "opened_date": "2026-10-01",
            "status": "Open",
            "severity": "High",
        },
    ]
    tickets, tkt_rejects, _ = clean_and_remap_tickets(raw_tickets, valid_ids, id_map, AS_OF)
    assert tickets == []
    assert len(tkt_rejects) == 1
