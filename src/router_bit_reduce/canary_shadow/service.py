"""Isolated dual-version canary shadow execution lane.

A ``CanaryShadowService`` runs the new thickness/moisture stratum-aware (v2)
pipeline against every incoming batch while the production (v1) engine keeps
serving its untouched leaderboard. The lane owns independent ingest,
normalization, reduction, gradient, gate and WAL services under a dedicated
shadow rule version, so no canary object can mutate production state.

Per-stratum normalization is the core fix: RPM/chipload moments and z-scores
are computed *inside* each (thickness tier, moisture tier) stratum instead of
pooling all boards, which restores the exact cutter ranking a thick-board
stratum would produce if it had been submitted as a standalone whole batch.
"""

from __future__ import annotations

import threading
from typing import Dict, List, Optional, Sequence, Tuple

from router_bit_reduce.canary_release_gate.models import (
    ReleaseGateConfig,
    ReleaseGateDecision,
    StratumCoverage,
)
from router_bit_reduce.canary_release_gate.service import CanaryReleaseGateService
from router_bit_reduce.chipload_grad_step.models import GradStepConfig
from router_bit_reduce.chipload_grad_step.service import ChiploadGradStepService
from router_bit_reduce.cutter_rank_reduce.models import (
    RankReductionResult,
    RankWeightVector,
    ShardAccumulatorState,
)
from router_bit_reduce.cutter_rank_reduce.service import CutterRankReduceService
from router_bit_reduce.flute_feed_norm.models import FeedNormConfig, SpeciesFeedStats
from router_bit_reduce.flute_feed_norm.service import FluteFeedNormService
from router_bit_reduce.mixed_batch_packing.models import StratumPackingPolicy
from router_bit_reduce.mixed_batch_packing.service import MixedBatchPackingService
from router_bit_reduce.tearout_risk_gate.models import TearoutGateConfig
from router_bit_reduce.tearout_risk_gate.service import TearoutRiskGateService
from router_bit_reduce.timber_spec_ingest.models import (
    CutterCandidateRecord,
    IngestBatchPolicy,
    NormalizedIngestItem,
)
from router_bit_reduce.timber_spec_ingest.service import TimberSpecIngestService
from router_bit_reduce.tooling_snap_wal.models import CommitReceipt, ToolingRuleSpec
from router_bit_reduce.tooling_snap_wal.service import ToolingSnapWalService

from .models import CanaryShadowReport, StratumShadowState


class CanaryShadowService:
    """Runs the v2 stratum-aware pipeline in a fully isolated namespace."""

    def __init__(
        self,
        shadow_rule: ToolingRuleSpec,
        db_path: str = ":memory:",
        packing_policy: Optional[StratumPackingPolicy] = None,
        gate_config: Optional[ReleaseGateConfig] = None,
    ) -> None:
        self._lock = threading.RLock()
        self._shadow_rule = shadow_rule
        self._wal = ToolingSnapWalService(db_path=db_path)
        self._wal.ensure_default_rule(shadow_rule)

        self._ingest = TimberSpecIngestService(
            IngestBatchPolicy(shadow_rule.version, shadow_rule.watermark_ts)
        )
        self._norm = FluteFeedNormService(FeedNormConfig(
            shadow_rule.version, shadow_rule.target_chipload_mm
        ))
        self._weights = RankWeightVector(rule_version=shadow_rule.version)
        self._reduce = CutterRankReduceService(self._weights)
        self._grad = ChiploadGradStepService(
            GradStepConfig(shadow_rule.version, shadow_rule.lr_base,
                           max_grad_norm=shadow_rule.max_grad_norm),
            self._weights,
        )
        self._gate = TearoutRiskGateService(TearoutGateConfig(
            shadow_rule.version, shadow_rule.tearout_limit
        ))
        self._packing = MixedBatchPackingService(
            packing_policy or StratumPackingPolicy(shadow_rule.version)
        )
        self._release_gate = CanaryReleaseGateService(
            gate_config or ReleaseGateConfig(shadow_rule.version)
        )

        # Streaming per-stratum state. We retain the bounded item list per
        # stratum (O(N) total) plus associative shifted-center moments, and
        # recompute each stratum ranking from the cumulative moments on every
        # batch. This makes the streaming result mathematically identical to
        # running the stratum as one independent whole batch at any point.
        self._strata: Dict[str, StratumShadowState] = {}
        self._stratum_items: Dict[str, List[NormalizedIngestItem]] = {}
        self._stratum_moments: Dict[str, Dict[str, SpeciesFeedStats]] = {}

    # ------------------------------------------------------------------ #
    # Accessors
    # ------------------------------------------------------------------ #
    @property
    def shadow_rule(self) -> ToolingRuleSpec:
        return self._shadow_rule

    @property
    def weights(self) -> RankWeightVector:
        return self._reduce.weights

    @property
    def stratum_keys(self) -> Tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._strata.keys()))

    def get_stratum_state(self, stratum_key: str) -> Optional[StratumShadowState]:
        with self._lock:
            return self._strata.get(stratum_key)

    def get_stratum_ranking(self, stratum_key: str) -> Optional[RankReductionResult]:
        with self._lock:
            state = self._strata.get(stratum_key)
            return state.ranking if state else None

    # ------------------------------------------------------------------ #
    # Standalone parity reference (independent whole-batch per stratum)
    # ------------------------------------------------------------------ #
    def run_standalone_stratum(
        self,
        records: Sequence[CutterCandidateRecord],
        stratum_key: str,
    ) -> RankReductionResult:
        """Run one stratum's records exactly as an independent standalone batch."""
        ingest = TimberSpecIngestService(
            IngestBatchPolicy(self._shadow_rule.version, self._shadow_rule.watermark_ts)
        )
        norm = FluteFeedNormService(
            FeedNormConfig(self._shadow_rule.version, self._shadow_rule.target_chipload_mm)
        )
        reducer = CutterRankReduceService(
            RankWeightVector(rule_version=self._shadow_rule.version)
        )
        ingested = ingest.ingest(records)
        stratum_items = [
            it for it in ingested.items
            if ingested.stratum_index.stratum_key(it.candidate_id) == stratum_key
        ]
        stats = norm.compute_species_stats(stratum_items)
        features = norm.normalize(stratum_items, shared_stats=stats).features
        state = reducer.reduce_shard(features, f"standalone-{stratum_key}")
        return reducer.finalize_ranking(state)

    def verify_stratum_parity(
        self,
        records: Sequence[CutterCandidateRecord],
        stratum_key: str,
    ) -> Tuple[bool, Tuple[str, ...]]:
        """Compare the streaming shadow ranking with the independent batch run."""
        streaming = self.get_stratum_ranking(stratum_key)
        if streaming is None:
            return False, ("stratum_not_observed",)
        standalone = self.run_standalone_stratum(records, stratum_key)
        return self._release_gate.check_stratum_parity(
            streaming.ranked_entries, standalone.ranked_entries
        )

    # ------------------------------------------------------------------ #
    # Streaming shadow ingestion
    # ------------------------------------------------------------------ #
    def ingest_batch(
        self,
        commit_key: str,
        records: Sequence[CutterCandidateRecord],
        apply_grad_step: bool = True,
        live_ranking_digest: str = "",
    ) -> CanaryShadowReport:
        """Feed a batch through the isolated v2 lane without touching live state."""
        with self._lock:
            ing = self._ingest.ingest(records)
            packing = self._packing.pack(
                ing.items, self._norm, stratum_index=ing.stratum_index
            )

            # Register the idempotency key BEFORE mutating streaming state so a
            # replayed commit short-circuits without double counting any stratum.
            receipt: CommitReceipt = self._wal.register_commit(
                f"canary::{commit_key}", self._shadow_rule.version,
                ing.total_input, ing.active_count, ing.canonical_digest,
                {"ingest_digest": ing.canonical_digest, "strata": list(packing.stratum_keys)},
            )
            if receipt.replayed:
                return CanaryShadowReport(
                    canary_rule_version=self._shadow_rule.version,
                    commit_key=commit_key,
                    replayed=True,
                    total_active=packing.total_active,
                    total_masked=packing.total_masked,
                    stratum_keys=packing.stratum_keys,
                    stratum_rank_digests={
                        key: state.ranking.ranking_digest
                        for key, state in sorted(self._strata.items())
                    },
                    shadow_receipt=receipt,
                    weights=self._reduce.weights,
                    live_ranking_digest=live_ranking_digest,
                )

            total_active = total_masked = 0
            for pack in packing.packs:
                total_active += pack.active_count
                total_masked += pack.masked_count
                # Append this batch's items (masked rows retained with their
                # zero-contribution flag) to the bounded stratum buffer.
                buffered = self._stratum_items.setdefault(pack.stratum_key, [])
                buffered.extend(pack.items)

                # Cumulative associative moments over everything seen so far.
                batch_stats = packing.stratum_stats[pack.stratum_key]
                prior_moments = self._stratum_moments.get(pack.stratum_key, {})
                cumulative_stats = self._norm.merge_species_stats(prior_moments, batch_stats)
                self._stratum_moments[pack.stratum_key] = cumulative_stats

                # Recompute the stratum ranking from the full cumulative view.
                # Fixed baseline weights + cumulative moments => identical to the
                # standalone whole-batch run regardless of arrival pattern.
                features = self._norm.normalize(
                    buffered, shared_stats=cumulative_stats
                ).features
                self._grad.accumulate_microbatch(features)
                shard = self._reduce.reduce_shard(
                    features, f"canary-{commit_key}-{pack.stratum_key}"
                )
                self._store_stratum_state(pack.stratum_key, shard, cumulative_stats, buffered)

            # The canary deliberately keeps the fixed baseline weight vector so
            # its ranking stays directly comparable to the independent whole
            # batch reference. Gradient micro-batches are still accumulated (and
            # isolated on version switch) but never applied to the shadow weights.
            if apply_grad_step:
                self._grad.apply_step()

            stratum_digests = {
                key: state.ranking.ranking_digest for key, state in sorted(self._strata.items())
            }
            return CanaryShadowReport(
                canary_rule_version=self._shadow_rule.version,
                commit_key=commit_key,
                replayed=False,
                total_active=total_active,
                total_masked=total_masked,
                stratum_keys=packing.stratum_keys,
                stratum_rank_digests=stratum_digests,
                shadow_receipt=receipt,
                weights=self._reduce.weights,
                live_ranking_digest=live_ranking_digest,
            )

    def _store_stratum_state(
        self,
        stratum_key: str,
        shard: ShardAccumulatorState,
        cumulative_stats: Dict[str, SpeciesFeedStats],
        buffered_items: Sequence[NormalizedIngestItem],
    ) -> None:
        ranking = self._reduce.finalize_ranking(shard)
        species_profiles: Dict[str, set] = {}
        for item in buffered_items:
            if item.active_mask:
                species_profiles.setdefault(item.species_code, set()).add(item.cutter_profile)
        self._strata[stratum_key] = StratumShadowState(
            stratum_key=stratum_key,
            rule_version=self._shadow_rule.version,
            accumulator=shard,
            ranking=ranking,
            active_count=shard.total_active,
            masked_count=shard.total_masked,
            species_profiles={
                species: tuple(sorted(profiles))
                for species, profiles in sorted(species_profiles.items())
            },
            moments=dict(cumulative_stats),
        )

    # ------------------------------------------------------------------ #
    # Release arbitration
    # ------------------------------------------------------------------ #
    def build_coverage(self) -> Dict[str, StratumCoverage]:
        coverage: Dict[str, StratumCoverage] = {}
        for key, state in sorted(self._strata.items()):
            coverage[key] = self._release_gate.evaluate_coverage(
                key, state.active_count, state.species_profiles
            )
        return coverage

    def decide_release(
        self, parity_mismatches_by_stratum: Optional[Dict[str, Tuple[str, ...]]] = None,
    ) -> ReleaseGateDecision:
        """Arbitrate release readiness from coverage and parity evidence."""
        return self._release_gate.decide(
            self.build_coverage(), parity_mismatches_by_stratum or {}
        )

    def close(self) -> None:
        with self._lock:
            self._wal.close()
