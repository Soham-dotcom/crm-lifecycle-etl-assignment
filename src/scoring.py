"""Config-driven lead scoring with recency decay and per-activity breakdowns."""

from __future__ import annotations

from collections import defaultdict
from datetime import date
from typing import Any, Dict, List, Tuple

from src.config import ScoringConfig


def _fmt_points(value: float) -> str:
    rounded = round(value, 4)
    if rounded == int(rounded):
        return str(int(rounded))
    return f"{rounded:.4f}".rstrip("0").rstrip(".")


def compute_lead_score_details(
    activities: List[Dict[str, Any]],
    as_of_date: date,
    scoring_cfg: ScoringConfig,
) -> Tuple[Dict[str, float], Dict[str, str]]:
    """Compute recency-weighted scores and compact per-activity-type breakdowns.

    Activities within recency_full_weight_days (inclusive) receive 1.0x weight;
    older activities receive stale_weight_multiplier (default 0.5x).
    Breakdown contributions are ordered by descending base weight, then activity type,
    and reconcile exactly to the final lead score.
    """
    by_lead_type: Dict[str, Dict[str, float]] = defaultdict(lambda: defaultdict(float))

    for act in activities:
        act_dt = date.fromisoformat(act["activity_date"])
        age_days = (as_of_date - act_dt).days
        if age_days < 0:
            continue
        act_type = act["activity_type"]
        base_weight = scoring_cfg.weights.get(act_type, 0.0)
        multiplier = (
            1.0
            if age_days <= scoring_cfg.recency_full_weight_days
            else scoring_cfg.stale_weight_multiplier
        )
        by_lead_type[act["lead_id"]][act_type] += base_weight * multiplier

    ordered_types = sorted(
        scoring_cfg.weights.keys(),
        key=lambda t: (-scoring_cfg.weights[t], t),
    )

    scores: Dict[str, float] = {}
    breakdowns: Dict[str, str] = {}

    for lead_id, type_totals in by_lead_type.items():
        total = round(sum(type_totals.values()), 4)
        scores[lead_id] = total

        parts: List[str] = []
        seen = set()
        for act_type in ordered_types:
            pts = round(type_totals.get(act_type, 0.0), 4)
            if pts > 0:
                parts.append(f"{act_type}:{_fmt_points(pts)}")
                seen.add(act_type)
        for act_type in sorted(type_totals.keys()):
            if act_type not in seen:
                pts = round(type_totals[act_type], 4)
                if pts > 0:
                    parts.append(f"{act_type}:{_fmt_points(pts)}")

        breakdowns[lead_id] = "; ".join(parts) if parts else "none"

    return scores, breakdowns


def compute_lead_scores(
    activities: List[Dict[str, Any]],
    as_of_date: date,
    scoring_cfg: ScoringConfig,
) -> Dict[str, float]:
    """Compute recency-weighted engagement score per surviving lead_id."""
    scores, _ = compute_lead_score_details(activities, as_of_date, scoring_cfg)
    return scores
