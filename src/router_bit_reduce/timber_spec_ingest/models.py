"""Data contracts for CNC timber specification and router-bit candidate ingestion."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Tuple


SENTINEL_MISSING = -999.0


@dataclass(frozen=True)
class CutterCandidateRecord:
    """Raw CNC router-bit candidate paired with a timber species machining spec."""

    candidate_id: str
    species_code: str
    cutter_profile: str
    shard_id: str
    event_ts: int
    wood_density_kgm3: float
    spindle_rpm: float
    feed_rate_mm_min: float
    flute_count: int
    helix_angle_deg: float
    raw_rank_score: float
    is_dull_mask: bool = False
    is_empty_pocket: bool = False
    board_thickness_mm: float = 0.0
    moisture_content_pct: float = 0.0


@dataclass(frozen=True)
class IngestBatchPolicy:
    """Version-scoped ingestion policy including causal watermark fence."""

    rule_version: int
    watermark_ts: int
    min_density_kgm3: float = 220.0
    max_density_kgm3: float = 1450.0
    min_spindle_rpm: float = 1000.0
    max_flute_count: int = 8
    sentinel_threshold: float = SENTINEL_MISSING
    # Inclusive upper edges (mm) of the canonical board-thickness tiers.
    thickness_tier_edges_mm: Tuple[float, ...] = (15.0, 22.0, 30.0)
    # Boards at or below this moisture percentage are classified kiln-dried.
    kiln_dry_moisture_pct: float = 18.0


@dataclass(frozen=True)
class NormalizedIngestItem:
    """Canonicalized candidate item ready for feed normalization and reduction.

    Thickness/moisture stratum labels are intentionally NOT stored on this
    high-frequency hot-path object; they live in a compact side-car map
    (``stratum_index``) so enabling the v2 feature adds zero per-item memory to
    the production v1 pipeline.
    """

    candidate_id: str
    species_code: str
    cutter_profile: str
    shard_id: str
    event_ts: int
    rule_version: int
    wood_density_kgm3: float
    spindle_rpm: float
    feed_rate_mm_min: float
    flute_count: int
    chipload_mm: float
    helix_angle_deg: float
    raw_rank_score: float
    active_mask: bool
    mask_reason: str


@dataclass(frozen=True)
class MaskedRecordAudit:
    """Audit entry for a record isolated by mask or causal watermark."""

    candidate_id: str
    species_code: str
    shard_id: str
    event_ts: int
    reason: str


@dataclass(frozen=True)
class StratumIndex:
    """Compact side-car mapping of candidate id -> thickness/moisture stratum.

    Kept separate from the per-item hot-path objects so the v1 production
    pipeline's per-record memory footprint is unchanged. A single interned
    string is shared per stratum key across all members.
    """

    thickness_by_id: Dict[str, float] = field(default_factory=dict)
    moisture_by_id: Dict[str, float] = field(default_factory=dict)
    stratum_by_id: Dict[str, str] = field(default_factory=dict)

    def stratum_key(self, candidate_id: str) -> str:
        return self.stratum_by_id.get(candidate_id, "")


@dataclass(frozen=True)
class IngestBatchResult:
    """Deterministic output bundle from ingesting a candidate batch."""

    rule_version: int
    watermark_ts: int
    total_input: int
    active_count: int
    masked_count: int
    future_gated_count: int
    items: Tuple[NormalizedIngestItem, ...]
    masked_audits: Tuple[MaskedRecordAudit, ...] = field(default_factory=tuple)
    species_counts: Dict[str, int] = field(default_factory=dict)
    stratum_counts: Dict[str, int] = field(default_factory=dict)
    stratum_index: StratumIndex = field(default_factory=StratumIndex)
    canonical_digest: str = ""
