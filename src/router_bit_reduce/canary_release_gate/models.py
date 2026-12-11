"""Data contracts for the canary shadow release arbitration gate."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Tuple


@dataclass(frozen=True)
class ReleaseGateConfig:
    """Tunable thresholds governing when a canary stratum ranking may go live."""

    rule_version: int
    min_profiles_per_bucket: int = 2
    min_active_per_stratum: int = 4
    # Ranking score deviation tolerated between canary and independent batches.
    score_parity_tolerance: float = 1e-12
    # Ranking position deviation tolerated (0 means exact order required).
    rank_parity_tolerance: int = 0


@dataclass(frozen=True)
class StratumCoverage:
    """Coverage and readiness view of one thickness/moisture stratum."""

    stratum_key: str
    active_count: int
    species_count: int
    bucket_profile_counts: Dict[str, int]
    ready_buckets: Tuple[str, ...]
    blocked_buckets: Tuple[Tuple[str, str], ...]
    meets_min_active: bool
    releasable: bool


@dataclass(frozen=True)
class ReleaseGateDecision:
    """Arbitration verdict explaining why a canary ranking is released or held."""

    canary_rule_version: int
    decision: str
    releasable_strata: Tuple[str, ...]
    blocked_strata: Tuple[str, ...]
    stratum_coverage: Dict[str, StratumCoverage]
    parity_passed: bool
    parity_mismatches: Tuple[str, ...]
    reasons: Tuple[str, ...] = field(default_factory=tuple)
