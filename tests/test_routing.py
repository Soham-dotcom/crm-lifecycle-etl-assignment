"""Unit tests for lead scoring, lifecycle precedence, and boundary conditions."""

from datetime import date, timedelta
from pathlib import Path

from src.config import load_rules
from src.routing import (
    TEAM_ACCOUNT_MGMT,
    TEAM_ENTERPRISE_SALES,
    TEAM_INSIDE_SALES,
    TEAM_MARKETING_NURTURE,
    TEAM_ONBOARDING,
    TEAM_REACTIVATION,
    TEAM_RENEWALS,
    TEAM_SERVICE,
    TEAM_SUPPRESSED,
    TEAM_WINBACK,
    route_leads,
)
from src.scoring import compute_lead_scores

AS_OF = date(2026, 11, 16)
RULES = load_rules(Path(__file__).resolve().parent.parent / "config" / "rules.yaml")


def _lead(lead_id="L1", created_date="2026-11-01", lead_status="New", company_size=100):
    return {
        "lead_id": lead_id,
        "first_name": "Alex",
        "last_name": "Test",
        "email": f"{lead_id.lower()}@example.com",
        "phone": None,
        "company": "Test Co",
        "company_size": company_size,
        "industry": "Tech",
        "country": "United States",
        "source": "Website",
        "lead_status": lead_status,
        "created_date": created_date,
        "owner": None,
    }


def _route_one(lead, acts=None, opps=None, orders=None, tickets=None, rules=RULES):
    acts = acts or []
    scores = compute_lead_scores(acts, AS_OF, rules.scoring)
    return route_leads([lead], acts, opps or [], orders or [], tickets or [], scores, AS_OF, rules)[0]


def test_scoring_recency_boundary_90_vs_91_days():
    d90 = (AS_OF - timedelta(days=90)).isoformat()
    d91 = (AS_OF - timedelta(days=91)).isoformat()
    acts = [
        {"activity_id": "A1", "lead_id": "L1", "activity_type": "web_visit", "activity_date": d90},
        {"activity_id": "A2", "lead_id": "L1", "activity_type": "web_visit", "activity_date": d91},
    ]
    scores = compute_lead_scores(acts, AS_OF, RULES.scoring)
    assert scores["L1"] == 4.5  # 3.0 + 1.5 fractional preserved


def test_customer_precedence_service_beats_renewal_and_keeps_renewal_flag():
    lead = _lead("L1")
    orders = [{"order_id": "O1", "lead_id": "L1", "order_date": "2025-12-15", "amount": 60000.0, "contract_end_date": "2026-12-15"}]
    tickets = [{"ticket_id": "T1", "lead_id": "L1", "opened_date": "2026-11-10", "status": "Escalated", "severity": "Low"}]
    dec = _route_one(lead, orders=orders, tickets=tickets)
    assert dec["lifecycle_stage"] == "Customer – At-Risk / Support"
    assert dec["assigned_team"] == TEAM_SERVICE
    assert dec["priority"] == "Critical"
    assert dec["in_renewal_window"] == 1
    assert dec["lifetime_value"] == 60000.0


def test_customer_renewal_boundaries_15_and_60_days():
    d15 = (AS_OF + timedelta(days=15)).isoformat()
    d16 = (AS_OF + timedelta(days=16)).isoformat()
    d60 = (AS_OF + timedelta(days=60)).isoformat()
    d61 = (AS_OF + timedelta(days=61)).isoformat()
    d_lapsed = (AS_OF - timedelta(days=1)).isoformat()

    assert _route_one(_lead(), orders=[{"order_id": "O1", "lead_id": "L1", "order_date": "2025-11-01", "amount": 10000.0, "contract_end_date": d15}])["priority"] == "Critical"
    dec16 = _route_one(_lead(), orders=[{"order_id": "O1", "lead_id": "L1", "order_date": "2025-11-01", "amount": 10000.0, "contract_end_date": d16}])
    assert dec16["assigned_team"] == TEAM_RENEWALS and dec16["priority"] == "High"

    dec60 = _route_one(_lead(), orders=[{"order_id": "O1", "lead_id": "L1", "order_date": "2025-11-01", "amount": 10000.0, "contract_end_date": d60}])
    assert dec60["assigned_team"] == TEAM_RENEWALS and dec60["in_renewal_window"] == 1

    dec61 = _route_one(_lead(), orders=[{"order_id": "O1", "lead_id": "L1", "order_date": "2025-11-01", "amount": 10000.0, "contract_end_date": d61}])
    assert dec61["assigned_team"] == TEAM_ACCOUNT_MGMT and dec61["in_renewal_window"] == 0

    dec_lapsed = _route_one(_lead(), orders=[{"order_id": "O1", "lead_id": "L1", "order_date": "2025-11-01", "amount": 10000.0, "contract_end_date": d_lapsed}])
    assert dec_lapsed["assigned_team"] == TEAM_WINBACK and dec_lapsed["lifecycle_stage"] == "Customer – Lapsed"


def test_customer_onboarding_boundary_30_vs_31_days():
    d30 = (AS_OF - timedelta(days=30)).isoformat()
    d31 = (AS_OF - timedelta(days=31)).isoformat()
    future_end = "2027-10-01"

    dec30 = _route_one(_lead(), orders=[{"order_id": "O1", "lead_id": "L1", "order_date": d30, "amount": 10000.0, "contract_end_date": future_end}])
    assert dec30["assigned_team"] == TEAM_ONBOARDING

    dec31 = _route_one(_lead(), orders=[{"order_id": "O1", "lead_id": "L1", "order_date": d31, "amount": 10000.0, "contract_end_date": future_end}])
    assert dec31["assigned_team"] == TEAM_ACCOUNT_MGMT


def test_disqualified_suppressed_unless_open_opportunity():
    dec_sup = _route_one(_lead(lead_status="Disqualified"))
    assert dec_sup["assigned_team"] == TEAM_SUPPRESSED and dec_sup["is_suppressed"] == 1

    dec_opp = _route_one(
        _lead(lead_status="Disqualified", company_size=100),
        opps=[{"opp_id": "P1", "lead_id": "L1", "stage": "Proposal", "amount": 50000.0, "close_date": "2026-12-20"}],
    )
    assert dec_opp["lifecycle_stage"] == "Opportunity"
    assert dec_opp["assigned_team"] == TEAM_ENTERPRISE_SALES
    assert dec_opp["is_suppressed"] == 0


def test_enterprise_vs_inside_sales_boundaries_and_missing_company_size():
    opp_small = [{"opp_id": "P1", "lead_id": "L1", "stage": "Qualification", "amount": 49999.0, "close_date": "2026-12-01"}]
    opp_big = [{"opp_id": "P1", "lead_id": "L1", "stage": "Qualification", "amount": 50000.0, "close_date": "2026-12-01"}]

    assert _route_one(_lead(company_size=None), opps=opp_small)["assigned_team"] == TEAM_INSIDE_SALES
    assert _route_one(_lead(company_size=499), opps=opp_small)["assigned_team"] == TEAM_INSIDE_SALES
    assert _route_one(_lead(company_size=500), opps=opp_small)["assigned_team"] == TEAM_ENTERPRISE_SALES
    assert _route_one(_lead(company_size=None), opps=opp_big)["assigned_team"] == TEAM_ENTERPRISE_SALES


def test_sql_mql_subscriber_dormant_and_closed_lost_boundaries():
    # Score == 60 (demo 35 + form 15 + 2*email_open 10 = 60) -> SQL
    acts_60 = [
        {"activity_id": "A1", "lead_id": "L1", "activity_type": "demo_request", "activity_date": "2026-11-10"},
        {"activity_id": "A2", "lead_id": "L1", "activity_type": "form_submit", "activity_date": "2026-11-10"},
        {"activity_id": "A3", "lead_id": "L1", "activity_type": "email_open", "activity_date": "2026-11-10"},
        {"activity_id": "A4", "lead_id": "L1", "activity_type": "email_open", "activity_date": "2026-11-10"},
    ]
    assert _route_one(_lead(), acts=acts_60)["lifecycle_stage"] == "Sales-qualified lead (SQL)"

    # Score == 25 (call 20 + email_open 5 = 25) -> MQL
    acts_25 = [
        {"activity_id": "A1", "lead_id": "L1", "activity_type": "call", "activity_date": "2026-11-10"},
        {"activity_id": "A2", "lead_id": "L1", "activity_type": "email_open", "activity_date": "2026-11-10"},
    ]
    dec_mql = _route_one(_lead(), acts=acts_25)
    assert dec_mql["lifecycle_stage"] == "Marketing-qualified lead (MQL)"
    assert dec_mql["assigned_team"] == TEAM_MARKETING_NURTURE

    # Score < 25 -> Subscriber
    dec_sub = _route_one(_lead(), acts=[{"activity_id": "A1", "lead_id": "L1", "activity_type": "web_visit", "activity_date": "2026-11-10"}])
    assert dec_sub["lifecycle_stage"] == "Subscriber"

    # Closed Lost
    dec_lost = _route_one(_lead(lead_status="Lost"))
    assert dec_lost["lifecycle_stage"] == "Closed Lost" and dec_lost["assigned_team"] == TEAM_REACTIVATION

    # Dormant (>90 days created, no recent activity)
    old_date = (AS_OF - timedelta(days=91)).isoformat()
    dec_dormant = _route_one(_lead(created_date=old_date))
    assert dec_dormant["lifecycle_stage"] == "Dormant" and dec_dormant["assigned_team"] == TEAM_REACTIVATION
