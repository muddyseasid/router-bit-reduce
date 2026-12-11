"""Canary shadow release arbitration gate.

The gate resolves the tension between two failure modes called out in the
production requirements:

* Waiting until every thickness/moisture stratum is complete stalls urgent
  orders, so *covered* strata must be releasable as soon as their ranking
  parity is proven against independent standalone batches.
* Releasing early risks omitting a suitable cutter profile, so a stratum is
  held until each observed (stratum, species) bucket carries at least the
  configured minimum number of distinct active profiles and active samples.

The gate is a pure function over accumulated canary coverage and the parity
report; it never mutates the live production ranking and needs only fixed-size
per-stratum counters, keeping memory at O(number of strata).
"""

from __future__ import annotations

from typing import Dict, Iterable, List, Mapping, Tuple

from router_bit_reduce.cutter_rank_reduce.models import RankedCutterScore

from .models import (
    ReleaseGateConfig,
    ReleaseGateDecision,
    StratumCoverage,
)


class CanaryReleaseGateService:
    """Decides which canary stratum rankings are safe to publish and why."""

    def __init__(self, config: ReleaseGateConfig) -> None:
        self._config = config

    @property
    def config(self) -> ReleaseGateConfig:
        return self._config

    def update_config(self, config: ReleaseGateConfig) -> None:
        if config.rule_version < 1:
            raise ValueError("rule_version must be >= 1")
        if config.min_profiles_per_bucket < 1 or config.min_active_per_stratum < 1:
            raise ValueError("coverage minimums must be >= 1")
        self._config = config

    def evaluate_coverage(
        self,
        stratum_key: str,
        active_count: int,
        species_profile_counts: Mapping[str, Tuple[str, ...]],
    ) -> StratumCoverage:
        """Evaluate readiness of one stratum from its observed profile coverage."""
        ready_buckets: List[str] = []
        blocked_buckets: List[Tuple[str, str]] = []
        bucket_profile_counts: Dict[str, int] = {}
        for species in sorted(species_profile_counts.keys()):
            profiles = species_profile_counts[species]
            bucket_key = f"{stratum_key}::{species}"
            bucket_profile_counts[bucket_key] = len(profiles)
            if len(profiles) >= self._config.min_profiles_per_bucket:
                ready_buckets.append(bucket_key)
            else:
                blocked_buckets.append((bucket_key, "insufficient_distinct_profiles"))

        meets_min_active = active_count >= self._config.min_active_per_stratum
        if not meets_min_active:
            for bucket_key in sorted(bucket_profile_counts.keys()):
                blocked_buckets.append((bucket_key, "below_min_active_samples"))
        releasable = bool(ready_buckets) and not blocked_buckets and meets_min_active
        return StratumCoverage(
            stratum_key=stratum_key,
            active_count=active_count,
            species_count=len(species_profile_counts),
            bucket_profile_counts=dict(sorted(bucket_profile_counts.items())),
            ready_buckets=tuple(sorted(set(ready_buckets))),
            blocked_buckets=tuple(sorted(set(blocked_buckets))),
            meets_min_active=meets_min_active,
            releasable=releasable,
        )

    @staticmethod
    def ranking_signature(ranked_entries: Iterable[RankedCutterScore]) -> Tuple[Tuple[str, str, int, float], ...]:
        """Canonical (species, profile, rank, rounded score) ordering signature."""
        return tuple(
            (
                entry.species_code,
                entry.cutter_profile,
                entry.rank_position,
                round(entry.mean_composite_score, 12),
            )
            for entry in ranked_entries
        )

    def check_stratum_parity(
        self,
        canary_ranking: Iterable[RankedCutterScore],
        standalone_ranking: Iterable[RankedCutterScore],
    ) -> Tuple[bool, Tuple[str, ...]]:
        """Compare a canary stratum ranking against its independent batch run."""
        mismatches: List[str] = []
        canary_sig = self.ranking_signature(canary_ranking)
        standalone_sig = self.ranking_signature(standalone_ranking)
        if [sig[:3] for sig in canary_sig] != [sig[:3] for sig in standalone_sig]:
            mismatches.append("rank_order_mismatch")
        for canary_row, standalone_row in zip(canary_sig, standalone_sig):
            if abs(canary_row[3] - standalone_row[3]) > self._config.score_parity_tolerance:
                mismatches.append(
                    f"score_drift:{canary_row[0]}/{canary_row[1]}"
                )
        if len(canary_sig) != len(standalone_sig):
            mismatches.append("ranking_length_mismatch")
        return (not mismatches), tuple(mismatches)

    def decide(
        self,
        coverage: Mapping[str, StratumCoverage],
        parity_mismatches_by_stratum: Mapping[str, Tuple[str, ...]],
    ) -> ReleaseGateDecision:
        """Produce the final release/hold decision with explicit rationale."""
        releasable: List[str] = []
        blocked: List[str] = []
        reasons: List[str] = []
        all_mismatches: List[str] = []

        for stratum_key in sorted(coverage.keys()):
            view = coverage[stratum_key]
            mismatches = parity_mismatches_by_stratum.get(stratum_key, ())
            all_mismatches.extend(f"{stratum_key}:{m}" for m in mismatches)
            if mismatches:
                blocked.append(stratum_key)
                reasons.append(
                    f"stratum {stratum_key} held: canary/standalone parity mismatch {list(mismatches)}"
                )
                continue
            if not view.releasable:
                blocked.append(stratum_key)
                reasons.append(
                    f"stratum {stratum_key} held: coverage gap {list(view.blocked_buckets)} "
                    f"(active={view.active_count}, min_active={self._config.min_active_per_stratum})"
                )
                continue
            releasable.append(stratum_key)
            reasons.append(
                f"stratum {stratum_key} released: {len(view.ready_buckets)} covered buckets, "
                f"{view.active_count} active samples, parity exact"
            )

        if not releasable:
            decision = "HOLD_ALL"
        elif blocked:
            decision = "PARTIAL_RELEASE"
        else:
            decision = "RELEASE_ALL"
        return ReleaseGateDecision(
            canary_rule_version=self._config.rule_version,
            decision=decision,
            releasable_strata=tuple(releasable),
            blocked_strata=tuple(blocked),
            stratum_coverage=dict(sorted(coverage.items())),
            parity_passed=not all_mismatches,
            parity_mismatches=tuple(all_mismatches),
            reasons=tuple(reasons),
        )
