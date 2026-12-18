# Customer Lifecycle Design & Routing Specification (Part A)

## 1. Design Principles

1. **One accountable owner per lead.** Every surviving clean lead is assigned to exactly one lifecycle stage and one team, with a priority (`Critical`, `High`, `Medium`, `Low`) and a human-readable reason citing concrete evidence (ticket IDs, expiry dates, deal amounts, or scores).
2. **Customer health before commercial outreach.** Active customers with urgent support issues are routed exclusively to **Service** so Renewals, Sales, or Marketing never pitch an account experiencing an unresolved outage or escalation.
3. **Independent commercial reporting.** `days_to_expiry` and `in_renewal_window` (0–60 days) are computed independently of team routing. A renewing customer held by **Service** still counts in renewal-window LTV reporting.
4. **Fan-out-safe aggregation.** Activities, opportunities, orders, and tickets are aggregated separately per surviving `lead_id` before combining, ensuring multiple tickets or touchpoints never inflate lifetime value.
5. **Reproducible reference date.** All age and window checks evaluate against the explicit `--as-of-date` parameter (`2026-11-16`), with inclusive range boundaries (`0` = today).

---

## 2. Lead Scoring Model

After deduplication and child-record remapping, each valid activity (`activity_date <= as_of_date`) is scored once using weights externalized in `config/rules.yaml`:

| Activity Type | Base Points | Rationale |
|---|---:|---|
| `demo_request` | 35 | Explicit buying intent |
| `meeting` | 30 | Direct two-way sales engagement |
| `call` | 20 | Active qualification conversation |
| `form_submit` | 15 | Inbound conversion / hand-raise |
| `email_open` | 5 | Passive engagement |
| `web_visit` | 3 | Top-of-funnel browsing |

- **Recency decay:** Activities within `0–90` days receive `1.0x` weight; activities older than `90` days receive `0.5x` weight. Fractional scores are preserved; leads with no valid activity score `0`.

---

## 3. Lifecycle Stages, Precedence & Team Ownership

Rules are evaluated **top-down (first match wins)** to resolve competing claims deterministically:

| Order | Lifecycle Stage | Entry Condition (after earlier rules) | Owning Team | Priority | Why This Team Owns It |
|---:|---|---|---|---|---|
| 1 | **Customer – At-Risk / Support** | Customer (≥ 1 valid order) with an urgent ticket (`Escalated`, or `High`-severity `Open`/`Pending`) | **Service** | Critical | Unresolved urgent support blocks all commercial outreach. |
| 2 | **Customer – Lapsed** | Customer whose furthest `contract_end_date < as_of_date` | **Win-back** | High | Subscription has expired; requires targeted win-back motion. |
| 3 | **Customer – Renewal Window** | Customer with `0 <= days_to_expiry <= 60` | **Renewals** | Critical (0–15d), High (16–60d) | Proactive renewal outreach before contract expiry. |
| 4 | **Customer – Onboarding** | Customer whose latest `order_date` is `0–30` days ago | **Customer Success (Onboarding)** | High | New/expanded customers need structured setup in their first 30 days. |
| 5 | **Customer – Active** | All remaining customers | **Account Management** | Medium | Healthy accounts managed for retention and expansion. |
| 6 | **Disqualified** | Non-customer with `lead_status = Disqualified` and no open opportunity | **Suppressed (Do Not Contact)** | Low | Kept out of active outreach queues; exported to `suppressed.csv` for audit only. |
| 7 | **Opportunity** | Non-customer with ≥ 1 open opportunity (`Qualification`, `Proposal`, `Negotiation`) | **Enterprise Sales** or **Inside Sales** | High | Active pipeline deal requiring dedicated deal execution. |
| 8 | **Sales-qualified lead (SQL)** | Recent (`created_date` or valid activity within 90d) AND (`lead_status = Qualified` OR `lead_score >= 60`) | **Enterprise Sales** or **Inside Sales** | High | High-intent prospect ready for direct sales outreach. |
| 9 | **Closed Lost** | `lead_status = Lost` OR has a `Closed Lost` opportunity | **Reactivation** | Low | Previously lost deals queued for timed re-engagement. |
| 10 | **Dormant** | Neither created nor active within the last 90 days | **Reactivation** | Low | Stale leads removed from active nurture/sales queues. |
| 11 | **Marketing-qualified lead (MQL)** | `25 <= lead_score < 60` | **Marketing Nurture** | Medium | Engaged prospects needing nurture to reach SQL readiness. |
| 12 | **Subscriber** | All remaining clean leads (`lead_score < 25`) | **Marketing Nurture** | Low | Early-stage contacts receiving introductory nurture. |

### Sales Tier Split (Stages 7 & 8)
- **Enterprise Sales:** `company_size >= 500` **OR** any open opportunity `amount >= $50,000`. Missing `company_size` alone never qualifies a lead for Enterprise Sales.
- **Inside Sales:** All other Opportunity and SQL leads.

### Precedence Example
Lead **`L0139`** has an `Escalated` ticket (`T00053`) and a `$60,000` contract expiring on `2026-12-15` (29 days out). Because Rule 1 beats Rule 3, `L0139` routes exclusively to **Service** (`Critical`), while `in_renewal_window = 1` ensures its `$60,000` LTV is still counted in renewal-window analytics.

---

## 4. Assumed Business Rules & Questions to Confirm

| Assumed Business Rule | Question to Confirm with Stakeholders |
|---|---|
| Urgent support owns the next action even near contract expiry. | Should Renewals receive a secondary alert when an unresolved case is within 7 days of expiry? |
| Renewals begin at 60 days and escalate to Critical at 15 days. | Do Enterprise accounts require a longer notice period (e.g., 90 days)? |
| Recent `Qualified` status or a score ≥ 60 qualifies a prospect for Sales. | What minimum evidence or BANT criteria should a rep require before accepting an SQL? |
| The furthest `contract_end_date` represents the active subscription term. | Can a single customer hold multiple independent subscriptions that renew on separate dates? |
| Normalized email is the canonical person identifier; invalid/missing emails are quarantined. | Should a verified phone number be sufficient to retain a lead when email is invalid? |
