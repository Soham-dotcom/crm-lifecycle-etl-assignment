"""Deterministic 12-stage lifecycle classification, team routing, and next-action engine."""

from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta
from typing import Any, Dict, List, Optional, Tuple

from src.config import RulesConfig

# Canonical team names
TEAM_SERVICE = "Service"
TEAM_WINBACK = "Win-back"
TEAM_RENEWALS = "Renewals"
TEAM_ONBOARDING = "Customer Success (Onboarding)"
TEAM_ACCOUNT_MGMT = "Account Management"
TEAM_ENTERPRISE_SALES = "Enterprise Sales"
TEAM_INSIDE_SALES = "Inside Sales"
TEAM_REACTIVATION = "Reactivation"
TEAM_MARKETING_NURTURE = "Marketing Nurture"
TEAM_SUPPRESSED = "Suppressed (Do Not Contact)"

OPERATIONAL_TEAMS: Tuple[str, ...] = (
    TEAM_SERVICE,
    TEAM_WINBACK,
    TEAM_RENEWALS,
    TEAM_ONBOARDING,
    TEAM_ACCOUNT_MGMT,
    TEAM_ENTERPRISE_SALES,
    TEAM_INSIDE_SALES,
    TEAM_REACTIVATION,
    TEAM_MARKETING_NURTURE,
)

ALL_TEAMS: Tuple[str, ...] = OPERATIONAL_TEAMS + (TEAM_SUPPRESSED,)

TEAM_FILENAMES: Dict[str, str] = {
    TEAM_SERVICE: "service.csv",
    TEAM_WINBACK: "win_back.csv",
    TEAM_RENEWALS: "renewals.csv",
    TEAM_ONBOARDING: "customer_success_onboarding.csv",
    TEAM_ACCOUNT_MGMT: "account_management.csv",
    TEAM_ENTERPRISE_SALES: "enterprise_sales.csv",
    TEAM_INSIDE_SALES: "inside_sales.csv",
    TEAM_REACTIVATION: "reactivation.csv",
    TEAM_MARKETING_NURTURE: "marketing_nurture.csv",
    TEAM_SUPPRESSED: "suppressed.csv",
}

OPEN_OPP_STAGES = {"Qualification", "Proposal", "Negotiation"}
STAGE_URGENCY = {"Negotiation": 0, "Proposal": 1, "Qualification": 2}
PRIORITY_ORDER = {"Critical": 0, "High": 1, "Medium": 2, "Low": 3}


def _fmt_money(amount: float) -> str:
    return f"${amount:,.0f}" if amount == int(amount) else f"${amount:,.2f}"


def _select_sales_team(
    company_size: Any,
    max_open_deal: float,
    rules: RulesConfig,
) -> Tuple[str, str]:
    size_hit = company_size is not None and company_size >= rules.thresholds.enterprise_company_size
    deal_hit = max_open_deal >= rules.thresholds.enterprise_deal_amount
    if size_hit and deal_hit:
        return (
            TEAM_ENTERPRISE_SALES,
            f"enterprise tier ({company_size} employees, {_fmt_money(max_open_deal)} deal)",
        )
    if size_hit:
        return TEAM_ENTERPRISE_SALES, f"enterprise tier ({company_size} employees)"
    if deal_hit:
        return TEAM_ENTERPRISE_SALES, f"enterprise tier ({_fmt_money(max_open_deal)} open deal)"
    return TEAM_INSIDE_SALES, "mid-market/SMB tier"


def route_leads(
    leads: List[Dict[str, Any]],
    activities: List[Dict[str, Any]],
    opportunities: List[Dict[str, Any]],
    orders: List[Dict[str, Any]],
    tickets: List[Dict[str, Any]],
    scores: Dict[str, float],
    as_of_date: date,
    rules: RulesConfig,
    score_breakdowns: Optional[Dict[str, str]] = None,
) -> List[Dict[str, Any]]:
    """Classify and route each clean surviving lead to exactly one stage and team.

    Each child table is aggregated independently by lead_id before combining so
    multiple tickets or activities can never multiply order lifetime value.
    Queue-only enrichments (recommended_action, action_due_date, score_breakdown)
    are derived from the winning decision without altering warehouse snapshot schema.
    """
    acts_by_lead: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for a in activities:
        acts_by_lead[a["lead_id"]].append(a)

    opps_by_lead: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for o in opportunities:
        opps_by_lead[o["lead_id"]].append(o)

    orders_by_lead: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for o in orders:
        orders_by_lead[o["lead_id"]].append(o)

    tickets_by_lead: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for t in tickets:
        tickets_by_lead[t["lead_id"]].append(t)

    t = rules.thresholds
    breakdowns = score_breakdowns or {}
    decisions: List[Dict[str, Any]] = []

    for lead in sorted(leads, key=lambda r: r["lead_id"]):
        lid = lead["lead_id"]
        lead_orders = orders_by_lead.get(lid, [])
        lead_tickets = tickets_by_lead.get(lid, [])
        lead_opps = opps_by_lead.get(lid, [])
        lead_acts = acts_by_lead.get(lid, [])
        score = float(scores.get(lid, 0.0))
        breakdown = breakdowns.get(lid, "none")

        # 1. Customer facts (independent of team assignment)
        is_customer = len(lead_orders) > 0
        lifetime_value = round(sum(o["amount"] for o in lead_orders), 2) if is_customer else 0.0
        latest_order_date = max(o["order_date"] for o in lead_orders) if is_customer else None
        latest_contract_end = (
            max(o["contract_end_date"] for o in lead_orders) if is_customer else None
        )
        days_to_expiry = (
            (date.fromisoformat(latest_contract_end) - as_of_date).days
            if latest_contract_end is not None
            else None
        )
        in_renewal_window = (
            is_customer
            and days_to_expiry is not None
            and 0 <= days_to_expiry <= t.renewal_window_days
        )

        # 2. Urgent tickets: any Escalated ticket, or High-severity Open/Pending ticket
        urgent_tickets = [
            tk
            for tk in lead_tickets
            if tk["status"] == "Escalated"
            or (tk["status"] in ("Open", "Pending") and tk["severity"] == "High")
        ]
        urgent_tickets.sort(
            key=lambda tk: (
                0 if tk["status"] == "Escalated" else 1,
                0 if tk["severity"] == "High" else 1,
                tk["opened_date"],
                tk["ticket_id"],
            )
        )

        # 3. Opportunities
        open_opps = [op for op in lead_opps if op["stage"] in OPEN_OPP_STAGES]
        open_opps.sort(
            key=lambda op: (STAGE_URGENCY.get(op["stage"], 9), -op["amount"], op["opp_id"])
        )
        closed_lost_opps = [op for op in lead_opps if op["stage"] == "Closed Lost"]
        max_open_deal = max((op["amount"] for op in open_opps), default=0.0)

        # 4. Recency (inclusive 0..recent_activity_days)
        created_age = (as_of_date - date.fromisoformat(lead["created_date"])).days
        has_recent_creation = 0 <= created_age <= t.recent_activity_days
        has_recent_activity = any(
            0
            <= (as_of_date - date.fromisoformat(a["activity_date"])).days
            <= t.recent_activity_days
            for a in lead_acts
        )
        is_recent = has_recent_creation or has_recent_activity

        is_suppressed = 0

        # 5. First-matching-rule-wins precedence (Rules 1..12)
        if is_customer and urgent_tickets:
            top_tk = urgent_tickets[0]
            stage = "Customer – At-Risk / Support"
            team = TEAM_SERVICE
            priority = "Critical"
            desc = (
                f"Escalated ticket {top_tk['ticket_id']}"
                if top_tk["status"] == "Escalated"
                else f"High-severity {top_tk['status']} ticket {top_tk['ticket_id']}"
            )
            if in_renewal_window and latest_contract_end is not None:
                reason = (
                    f"{desc} needs resolution before the {latest_contract_end} renewal "
                    f"({days_to_expiry}d left, {_fmt_money(lifetime_value)} LTV)."
                )
                recommended_action = f"Resolve ticket {top_tk['ticket_id']} before the {latest_contract_end} renewal."
            else:
                reason = f"{desc} requires Service resolution before outreach ({_fmt_money(lifetime_value)} LTV)."
                recommended_action = (
                    f"Resolve ticket {top_tk['ticket_id']} before resuming outreach."
                )

        elif is_customer and days_to_expiry is not None and days_to_expiry < 0:
            stage = "Customer – Lapsed"
            team = TEAM_WINBACK
            priority = "High"
            reason = (
                f"Contract expired on {latest_contract_end} ({abs(days_to_expiry)}d ago); "
                f"{_fmt_money(lifetime_value)} LTV eligible for win-back."
            )
            recommended_action = "Review the expired contract and prepare a win-back call."

        elif is_customer and in_renewal_window and days_to_expiry is not None:
            stage = "Customer – Renewal Window"
            team = TEAM_RENEWALS
            priority = "Critical" if days_to_expiry <= t.renewal_critical_days else "High"
            reason = (
                f"Contract expires on {latest_contract_end} ({days_to_expiry}d remaining); "
                f"{_fmt_money(lifetime_value)} LTV in {t.renewal_window_days}-day renewal window."
            )
            recommended_action = (
                f"Contact the customer about the {latest_contract_end} contract expiry."
            )

        elif (
            is_customer
            and latest_order_date is not None
            and 0
            <= (as_of_date - date.fromisoformat(latest_order_date)).days
            <= t.onboarding_window_days
        ):
            days_since_order = (as_of_date - date.fromisoformat(latest_order_date)).days
            stage = "Customer – Onboarding"
            team = TEAM_ONBOARDING
            priority = "High"
            reason = (
                f"Recent purchase on {latest_order_date} ({days_since_order}d ago, "
                f"{_fmt_money(lifetime_value)} LTV); active {t.onboarding_window_days}-day onboarding window."
            )
            recommended_action = f"Arrange the setup session for the {latest_order_date} purchase."

        elif is_customer:
            stage = "Customer – Active"
            team = TEAM_ACCOUNT_MGMT
            priority = "Medium"
            reason = (
                f"Healthy active customer ({_fmt_money(lifetime_value)} LTV); "
                f"contract runs until {latest_contract_end}."
            )
            recommended_action = "Schedule an account health review."

        elif lead["lead_status"] == "Disqualified" and not open_opps:
            stage = "Disqualified"
            team = TEAM_SUPPRESSED
            priority = "Low"
            is_suppressed = 1
            reason = "Lead marked Disqualified with no open opportunity; suppressed from outreach."
            recommended_action = "Do not contact"

        elif open_opps:
            top_opp = open_opps[0]
            team, tier_note = _select_sales_team(lead["company_size"], max_open_deal, rules)
            stage = "Opportunity"
            priority = "High"
            reason = (
                f"Open opportunity {top_opp['opp_id']} in {top_opp['stage']} "
                f"({_fmt_money(top_opp['amount'])}, close {top_opp['close_date']}); {tier_note}."
            )
            recommended_action = f"Follow up on open deal {top_opp['opp_id']} ({top_opp['stage']}) and confirm the next milestone."

        elif is_recent and (lead["lead_status"] == "Qualified" or score >= t.sql_score):
            team, tier_note = _select_sales_team(lead["company_size"], 0.0, rules)
            stage = "Sales-qualified lead (SQL)"
            priority = "High"
            qualifiers = []
            if lead["lead_status"] == "Qualified":
                qualifiers.append("status=Qualified")
            if score >= t.sql_score:
                qualifiers.append(f"score={score:g} >= {t.sql_score:g}")
            reason = f"Recent prospect qualified via {' and '.join(qualifiers)}; {tier_note}."
            recommended_action = "Arrange a qualification call."

        elif lead["lead_status"] == "Lost" or closed_lost_opps:
            stage = "Closed Lost"
            team = TEAM_REACTIVATION
            priority = "Low"
            if closed_lost_opps:
                opp_ids = ", ".join(op["opp_id"] for op in closed_lost_opps)
                reason = f"Closed Lost opportunity ({opp_ids}) with no active deal; queued for reactivation."
            else:
                reason = "Lead marked Lost with no open opportunity; queued for reactivation."
            recommended_action = "Review the loss reason before considering re-engagement."

        elif not is_recent:
            stage = "Dormant"
            team = TEAM_REACTIVATION
            priority = "Low"
            reason = (
                f"No creation or valid activity within the last {t.recent_activity_days} days "
                f"(created {lead['created_date']}, score={score:g}); queued for reactivation."
            )
            recommended_action = "Review eligibility for reactivation."

        elif score >= t.mql_score:
            stage = "Marketing-qualified lead (MQL)"
            team = TEAM_MARKETING_NURTURE
            priority = "Medium"
            reason = (
                f"Engagement score {score:g} meets MQL threshold "
                f"({t.mql_score:g} <= score < {t.sql_score:g}); queued for marketing nurture."
            )
            recommended_action = "Select relevant follow-up material."

        else:
            stage = "Subscriber"
            team = TEAM_MARKETING_NURTURE
            priority = "Low"
            reason = (
                f"Early-stage prospect (score={score:g} < {t.mql_score:g}, created {lead['created_date']}); "
                f"queued for introductory nurture."
            )
            recommended_action = "Prepare an introductory nurture message."

        if is_suppressed:
            action_due_date = ""
        else:
            offset_days = rules.action_due_offsets_days[priority]
            action_due_date = (as_of_date + timedelta(days=offset_days)).isoformat()

        decisions.append(
            {
                "lead_id": lid,
                "as_of_date": as_of_date.isoformat(),
                "rule_version": rules.rule_version,
                "is_customer": 1 if is_customer else 0,
                "lifetime_value": lifetime_value,
                "latest_order_date": latest_order_date,
                "latest_contract_end_date": latest_contract_end,
                "days_to_expiry": days_to_expiry,
                "in_renewal_window": 1 if in_renewal_window else 0,
                "lead_score": score,
                "score_breakdown": breakdown,
                "lifecycle_stage": stage,
                "assigned_team": team,
                "priority": priority,
                "routing_reason": reason,
                "recommended_action": recommended_action,
                "action_due_date": action_due_date,
                "is_suppressed": is_suppressed,
            }
        )

    return decisions
