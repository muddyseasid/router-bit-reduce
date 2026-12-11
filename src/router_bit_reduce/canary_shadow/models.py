"""Data contracts for the dual-version canary shadow execution lane."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Tuple

from router_bit_reduce.cutter_rank_reduce.models import (
    RankReductionResult,
    RankWeightVector,
    ShardAccumulatorState,
)
from router_bit_reduce.tooling_snap_wal.models import CommitReceipt


@dataclass(frozen=True)
class StratumShadowState:
    """Isolated streaming accumulator and ranking for one thickness/moisture stratum."""

    stratum_key: str
    rule_version: int
    accumulator: ShardAccumulatorState
    ranking: RankReductionResult
    active_count: int
    masked_count: int
    species_profiles: Dict[str, Tuple[str, ...]] = field(default_factory=dict)
    # Cumulative shifted-center moments per species for this stratum.
    moments: Dict[str, object] = field(default_factory=dict)


@dataclass(frozen=True)
class CanaryShadowReport:
    """Result of feeding one batch through the isolated canary (v2) lane."""

    canary_rule_version: int
    commit_key: str
    replayed: bool
    total_active: int
    total_masked: int
    stratum_keys: Tuple[str, ...]
    stratum_rank_digests: Dict[str, str]
    shadow_receipt: CommitReceipt
    weights: RankWeightVector
    live_ranking_digest: str
