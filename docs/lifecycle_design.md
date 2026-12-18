# Customer Lifecycle Design & Routing Specification (Part A)

## 1. Design Principles

1. **One accountable owner per lead.** Every surviving clean lead is assigned to exactly one lifecycle stage and one team, with a priority (`Critical`, `High`, `Medium`, `Low`), a concrete `recommended_action`, a proposed `action_due_date`, and a `routing_reason` citing ticket IDs, expiry dates, deal amounts, or scores.
2. **Customer health before commercial outreach.** Customers with urgent unresolved support issues route exclusively to **Service** so Renewals, Sales, or Marketing never pitch an account experiencing an escalation.
3. **Independent commercial reporting.** `days_to_expiry` and `in_renewal_window` (0–60 days) are computed independently of team routing, so renewing accounts held by **Service** still count in renewal-window LTV.
4. **Fan-out-safe aggregation & reproducible date.** Child tables are aggregated independently per surviving `lead_id` against the explicit `--as-of-date` parameter (`2026-11-16`, inclusive boundaries).

---

## 2. Lead Scoring Model

Each valid activity (`activity_date <= as_of_date`) is scored once after deduplication and FK remapping (`config/rules.yaml`):
- **Weights:** `demo_request` (+35), `meeting` (+30), `call` (+20), `form_submit` (+15), `email_open` (+5), `web_visit` (+3).
- **Recency decay:** `1.0x` through day 90; `0.5x` after day 90. Fractional scores are preserved; queue exports include a compact `score_breakdown` reconciling to `lead_score`.

---

## 3. Lifecycle Stages, Precedence & Team Ownership

Rules evaluate **top-down (first match wins)**. Proposed calendar-day SLA deadlines from `as_of_date`: **Critical = +0d**, **High = +1d**, **Medium = +3d**, **Low = +7d** (blank for Disqualified).

| Order | Lifecycle Stage | Entry Condition (after earlier rules) | Owning Team | Priority | Why This Team Owns It |
|---:|---|---|---|---|---|
| 1 | **Customer – At-Risk / Support** | Customer (≥ 1 valid order) with an `Escalated` ticket or `High`-severity `Open`/`Pending` ticket | **Service** | Critical | Urgent support blocks all commercial outreach. |
| 2 | **Customer – Lapsed** | Customer whose furthest `contract_end_date < as_of_date` | **Win-back** | High | Expired contract requires targeted win-back. |
| 3 | **Customer – Renewal Window** | Customer with `0 <= days_to_expiry <= 60` | **Renewals** | Critical (0–15d), High (16–60d) | Proactive renewal outreach before expiry. |
| 4 | **Customer – Onboarding** | Customer whose latest `order_date` is `0–30` days ago | **Customer Success (Onboarding)** | High | Structured onboarding in the first 30 days. |
| 5 | **Customer – Active** | All remaining customers | **Account Management** | Medium | Ongoing retention and expansion management. |
| 6 | **Disqualified** | Non-customer with `lead_status = Disqualified` and no open opportunity | **Suppressed (Do Not Contact)** | Low | Excluded from outreach; `suppressed.csv` audit only. |
| 7 | **Opportunity** | Non-customer with ≥ 1 open opportunity (`Qualification`, `Proposal`, `Negotiation`) | **Enterprise Sales** / **Inside Sales** | High | Active deal execution by account/deal tier. |
| 8 | **Sales-qualified lead (SQL)** | Recent (created or valid activity ≤ 90d) AND (`lead_status = Qualified` OR `lead_score >= 60`) | **Enterprise Sales** / **Inside Sales** | High | High-intent prospect ready for direct sales outreach. |
| 9 | **Closed Lost** | `lead_status = Lost` OR has a `Closed Lost` opportunity | **Reactivation** | Low | Previously lost deals queued for timed re-engagement. |
| 10 | **Dormant** | Neither created nor active within the last 90 days | **Reactivation** | Low | Stale leads kept out of active sales/nurture queues. |
| 11 | **Marketing-qualified lead (MQL)** | `25 <= lead_score < 60` | **Marketing Nurture** | Medium | Engaged prospects needing nurture to reach SQL. |
| 12 | **Subscriber** | All remaining clean leads (`lead_score < 25`) | **Marketing Nurture** | Low | Early-stage contacts entering introductory nurture. |

- **Sales tier split (Stages 7 & 8):** **Enterprise Sales** when `company_size >= 500` or any open deal `>= $50,000` (missing `company_size` alone never triggers Enterprise); otherwise **Inside Sales**.
- **Precedence example (`L0139`):** Escalated ticket `T00053` beats the `2026-12-15` renewal. Service owns the single queue entry (due `2026-11-16`), while `in_renewal_window = 1` preserves the `$60,000` LTV in renewal reporting.

---

## 4. Assumed Business Rules & Questions to Confirm

| Assumed Business Rule | Question to Confirm with Stakeholders |
|---|---|
| Urgent support owns the next action even near contract expiry. | Should Renewals receive a secondary alert when an unresolved case is within 7 days of expiry? |
| Renewals begin at 60 days and escalate to Critical at 15 days. | Do Enterprise accounts require a longer renewal notice window (e.g., 90 days)? |
| Recent `Qualified` status or a score ≥ 60 qualifies a prospect for Sales. | What minimum qualification evidence should a rep require before accepting an SQL? |
| The furthest `contract_end_date` represents the current subscription term. | Can one customer hold multiple independent subscriptions that renew on separate dates? |
| Normalized email is the canonical identity key; invalid/missing emails are quarantined. | Should a verified phone number be enough to retain a lead when email is invalid? |
| Proposed SLA deadlines use calendar-day offsets (0 / 1 / 3 / 7 days). | Should due dates use business days instead, and do Sales and Service need separate SLA targets? |
