"""Config-driven lead scoring with recency decay."""

from __future__ import annotations

from collections import defaultdict
from datetime import date
from typing import Any, Dict, List

from src.config import ScoringConfig


def compute_lead_scores(
    activities: List[Dict[str, Any]],
    as_of_date: date,
    scoring_cfg: ScoringConfig,
) -> Dict[str, float]:
    """Compute recency-weighted engagement score per surviving lead_id.

    Activities within recency_full_weight_days (inclusive) receive 1.0x weight;
    older activities receive stale_weight_multiplier (default 0.5x).
    Fractional scores are preserved.
    """
    totals: Dict[str, float] = defaultdict(float)

    for act in activities:
        act_dt = date.fromisoformat(act["activity_date"])
        age_days = (as_of_date - act_dt).days
        if age_days < 0:
            continue
        base_weight = scoring_cfg.weights.get(act["activity_type"], 0.0)
        multiplier = (
            1.0
            if age_days <= scoring_cfg.recency_full_weight_days
            else scoring_cfg.stale_weight_multiplier
        )
        totals[act["lead_id"]] += base_weight * multiplier

    return {lead_id: round(score, 4) for lead_id, score in totals.items()}
