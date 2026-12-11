"""Data contracts for mixed thickness/moisture micro-batch dynamic packing."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Tuple

from router_bit_reduce.flute_feed_norm.models import SpeciesFeedStats
from router_bit_reduce.timber_spec_ingest.models import NormalizedIngestItem


@dataclass(frozen=True)
class StratumPackingPolicy:
    """Version-scoped policy that defines canonical timber strata for packing."""

    rule_version: int
    thickness_tier_edges_mm: Tuple[float, ...] = (15.0, 22.0, 30.0)
    kiln_dry_moisture_pct: float = 18.0
    # Minimum distinct active cutter profiles per (stratum, species) before a
    # ranking may be released, preventing premature leaderboard publication.
    min_profiles_per_bucket: int = 2
    # Minimum active observations per stratum before it becomes releasable.
    min_active_per_stratum: int = 4


@dataclass(frozen=True)
class StratumPack:
    """One canonically packed stratum micro-batch and its coverage summary."""

    stratum_key: str
    thickness_tier: str
    moisture_tier: str
    rule_version: int
    active_count: int
    masked_count: int
    species: Tuple[str, ...]
    items: Tuple[NormalizedIngestItem, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class MixedBatchPackingResult:
    """Deterministic output of partitioning an ingest batch into stratum packs."""

    rule_version: int
    total_active: int
    total_masked: int
    stratum_keys: Tuple[str, ...]
    packs: Tuple[StratumPack, ...] = field(default_factory=tuple)
    stratum_active_counts: Dict[str, int] = field(default_factory=dict)
    stratum_species_profiles: Dict[str, Dict[str, Tuple[str, ...]]] = field(default_factory=dict)
    stratum_stats: Dict[str, Dict[str, SpeciesFeedStats]] = field(default_factory=dict)
