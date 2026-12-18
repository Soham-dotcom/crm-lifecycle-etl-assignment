"""Configuration loader and validator for externalized lifecycle rules."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Dict

import yaml

REQUIRED_PRIORITIES = ("Critical", "High", "Medium", "Low")


class RuleEffectiveDateError(ValueError):
    """Raised when a pipeline run date precedes the configured rule version's effective_date."""


@dataclass(frozen=True)
class ScoringConfig:
    weights: Dict[str, float]
    recency_full_weight_days: int
    stale_weight_multiplier: float


@dataclass(frozen=True)
class ThresholdsConfig:
    sql_score: float
    mql_score: float
    enterprise_company_size: int
    enterprise_deal_amount: float
    renewal_window_days: int
    renewal_critical_days: int
    onboarding_window_days: int
    recent_activity_days: int


@dataclass(frozen=True)
class RulesConfig:
    rule_version: str
    effective_date: date
    scoring: ScoringConfig
    thresholds: ThresholdsConfig
    action_due_offsets_days: Dict[str, int]


def validate_rule_effective_date(as_of_date: date, rules: RulesConfig) -> None:
    """Ensure the pipeline run date is on or after the rule version's effective_date."""
    if as_of_date < rules.effective_date:
        raise RuleEffectiveDateError(
            f"Rule version {rules.rule_version} is not effective until {rules.effective_date.isoformat()}; "
            f"cannot apply to as_of_date={as_of_date.isoformat()}."
        )


def load_rules(config_path: Path) -> RulesConfig:
    """Load and validate rules from a YAML configuration file."""
    if not config_path.exists():
        raise FileNotFoundError(f"Rules config not found: {config_path}")

    with config_path.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)

    if not isinstance(raw, dict):
        raise ValueError("Rules config must be a YAML mapping")

    rule_version = str(raw.get("rule_version", "")).strip()
    if not rule_version:
        raise ValueError("rule_version is required")

    effective_date = date.fromisoformat(str(raw["effective_date"]))

    scoring_raw = raw["scoring"]
    weights = {str(k): float(v) for k, v in scoring_raw["weights"].items()}
    if not weights or any(v < 0 for v in weights.values()):
        raise ValueError("Scoring weights must be non-empty and non-negative")

    scoring = ScoringConfig(
        weights=weights,
        recency_full_weight_days=int(scoring_raw["recency_full_weight_days"]),
        stale_weight_multiplier=float(scoring_raw["stale_weight_multiplier"]),
    )
    if scoring.recency_full_weight_days < 0 or not (0.0 <= scoring.stale_weight_multiplier <= 1.0):
        raise ValueError("Invalid scoring recency parameters")

    t_raw = raw["thresholds"]
    thresholds = ThresholdsConfig(
        sql_score=float(t_raw["sql_score"]),
        mql_score=float(t_raw["mql_score"]),
        enterprise_company_size=int(t_raw["enterprise_company_size"]),
        enterprise_deal_amount=float(t_raw["enterprise_deal_amount"]),
        renewal_window_days=int(t_raw["renewal_window_days"]),
        renewal_critical_days=int(t_raw["renewal_critical_days"]),
        onboarding_window_days=int(t_raw["onboarding_window_days"]),
        recent_activity_days=int(t_raw["recent_activity_days"]),
    )
    if thresholds.mql_score < 0 or thresholds.sql_score <= thresholds.mql_score:
        raise ValueError("Expected 0 <= mql_score < sql_score")
    if thresholds.renewal_critical_days > thresholds.renewal_window_days:
        raise ValueError("renewal_critical_days cannot exceed renewal_window_days")

    offsets_raw = raw.get("action_due_offsets_days")
    if not isinstance(offsets_raw, dict):
        raise ValueError("action_due_offsets_days mapping is required")

    offsets: Dict[str, int] = {}
    for prio in REQUIRED_PRIORITIES:
        if prio not in offsets_raw:
            raise ValueError(f"Missing action_due_offsets_days entry for priority '{prio}'")
        val = offsets_raw[prio]
        if isinstance(val, bool) or not isinstance(val, int) or val < 0:
            raise ValueError(f"action_due_offsets_days['{prio}'] must be a non-negative integer")
        offsets[prio] = val

    return RulesConfig(
        rule_version=rule_version,
        effective_date=effective_date,
        scoring=scoring,
        thresholds=thresholds,
        action_due_offsets_days=offsets,
    )
