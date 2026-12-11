"""Dynamic mixed micro-batch packing keyed on board thickness/moisture strata.

The packer is a pure, deterministic partitioner inserted between the ingestion
service and the feed-normalization service. Stratum membership is read from the
ingest result's compact :class:`StratumIndex` side-car rather than from the
hot-path item objects, so the production v1 pipeline keeps its original
per-record memory footprint. The packer reuses the existing associative
``merge_species_stats`` machinery so statistics computed inside one stratum are
bit-identical to the statistics produced when that stratum is ingested as an
independent standalone whole batch. Packing never buffers pairwise candidate
history: per-call working memory is bounded by the input batch size, keeping
the streaming pipeline O(N).
"""

from __future__ import annotations

from typing import Dict, Iterable, List, Optional, Tuple

from router_bit_reduce.flute_feed_norm.models import SpeciesFeedStats
from router_bit_reduce.flute_feed_norm.service import FluteFeedNormService
from router_bit_reduce.timber_spec_ingest.models import (
    NormalizedIngestItem,
    StratumIndex,
)

from .models import (
    MixedBatchPackingResult,
    StratumPack,
    StratumPackingPolicy,
)


class MixedBatchPackingService:
    """Partitions normalized ingest items into canonical thickness/moisture packs."""

    def __init__(self, policy: StratumPackingPolicy) -> None:
        self._policy = policy

    @property
    def policy(self) -> StratumPackingPolicy:
        return self._policy

    def update_policy(self, policy: StratumPackingPolicy) -> None:
        if policy.rule_version < 1:
            raise ValueError("rule_version must be >= 1")
        if policy.min_profiles_per_bucket < 1:
            raise ValueError("min_profiles_per_bucket must be >= 1")
        if policy.min_active_per_stratum < 1:
            raise ValueError("min_active_per_stratum must be >= 1")
        self._policy = policy

    @staticmethod
    def _split_stratum(stratum_key: str) -> Tuple[str, str]:
        thickness_tier, _, moisture_tier = stratum_key.partition("|")
        return thickness_tier, moisture_tier

    def pack(
        self,
        items: Iterable[NormalizedIngestItem],
        norm_service: FluteFeedNormService,
        stratum_index: Optional[StratumIndex] = None,
    ) -> MixedBatchPackingResult:
        """Partition items per stratum and compute per-stratum species stats.

        Dull tools, empty pockets, and other masked rows stay inside their
        stratum pack with ``active_mask=False`` so downstream zero-contribution
        masking is preserved exactly as in the single-batch pipeline.
        """
        item_list = list(items)
        index = stratum_index or StratumIndex()
        grouped: Dict[str, List[NormalizedIngestItem]] = {}
        for item in item_list:
            stratum_key = index.stratum_key(item.candidate_id)
            if not stratum_key:
                # Boards without thickness/moisture metadata cannot be stratified.
                stratum_key = "unstratified"
            grouped.setdefault(stratum_key, []).append(item)

        packs: List[StratumPack] = []
        stratum_active_counts: Dict[str, int] = {}
        stratum_species_profiles: Dict[str, Dict[str, Tuple[str, ...]]] = {}
        stratum_stats: Dict[str, Dict[str, SpeciesFeedStats]] = {}
        total_active = total_masked = 0

        for stratum_key in sorted(grouped.keys()):
            stratum_items = sorted(grouped[stratum_key], key=self._canonical_item_key)
            thickness_tier, moisture_tier = self._split_stratum(stratum_key)
            active_items = [it for it in stratum_items if it.active_mask]
            masked_count = len(stratum_items) - len(active_items)
            total_active += len(active_items)
            total_masked += masked_count
            stratum_active_counts[stratum_key] = len(active_items)

            profiles: Dict[str, set] = {}
            for it in active_items:
                profiles.setdefault(it.species_code, set()).add(it.cutter_profile)
            stratum_species_profiles[stratum_key] = {
                species: tuple(sorted(profile_set))
                for species, profile_set in sorted(profiles.items())
            }

            # Per-stratum stats are computed with the same associative service
            # used by the standalone whole-batch path, guaranteeing parity.
            stratum_stats[stratum_key] = norm_service.compute_species_stats(stratum_items)

            packs.append(
                StratumPack(
                    stratum_key=stratum_key,
                    thickness_tier=thickness_tier,
                    moisture_tier=moisture_tier,
                    rule_version=self._policy.rule_version,
                    active_count=len(active_items),
                    masked_count=masked_count,
                    species=tuple(sorted({it.species_code for it in stratum_items})),
                    items=tuple(stratum_items),
                )
            )

        return MixedBatchPackingResult(
            rule_version=self._policy.rule_version,
            total_active=total_active,
            total_masked=total_masked,
            stratum_keys=tuple(sorted(grouped.keys())),
            packs=tuple(packs),
            stratum_active_counts=dict(sorted(stratum_active_counts.items())),
            stratum_species_profiles=stratum_species_profiles,
            stratum_stats=stratum_stats,
        )

    @staticmethod
    def merge_packing_stats(
        norm_service: FluteFeedNormService,
        left: Dict[str, Dict[str, SpeciesFeedStats]],
        right: Dict[str, Dict[str, SpeciesFeedStats]],
    ) -> Dict[str, Dict[str, SpeciesFeedStats]]:
        """Associatively merge two per-stratum species-stat maps without drift."""
        merged: Dict[str, Dict[str, SpeciesFeedStats]] = {key: dict(stats) for key, stats in left.items()}
        for stratum_key, stats_map in right.items():
            if stratum_key not in merged:
                merged[stratum_key] = dict(stats_map)
                continue
            merged[stratum_key] = norm_service.merge_species_stats(merged[stratum_key], stats_map)
        return dict(sorted(merged.items()))

    @staticmethod
    def _canonical_item_key(item: NormalizedIngestItem) -> Tuple[str, int, str, str]:
        return item.species_code, item.event_ts, item.candidate_id, item.shard_id
