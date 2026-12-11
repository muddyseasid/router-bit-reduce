"""Unit tests for mixed thickness/moisture dynamic micro-batch packing."""

from __future__ import annotations

import unittest

from router_bit_reduce.flute_feed_norm.models import FeedNormConfig
from router_bit_reduce.flute_feed_norm.service import FluteFeedNormService
from router_bit_reduce.mixed_batch_packing.models import StratumPackingPolicy
from router_bit_reduce.mixed_batch_packing.service import MixedBatchPackingService
from router_bit_reduce.timber_spec_ingest.models import IngestBatchPolicy
from router_bit_reduce.timber_spec_ingest.service import TimberSpecIngestService
from router_bit_reduce.cutter_parity_probe.service import CutterParityProbeService
from router_bit_reduce.cutter_parity_probe.models import SyntheticBatchSpec


def _ingest(records, version=2, watermark_ts=1700001000):
    return TimberSpecIngestService(
        IngestBatchPolicy(version, watermark_ts)
    ).ingest(records)


class TestMixedBatchPacking(unittest.TestCase):
    """Verify canonical stratum partitioning, stats, and standalone parity."""

    def setUp(self) -> None:
        self.probe = CutterParityProbeService()
        self.records = self.probe.generate_synthetic_batch(
            SyntheticBatchSpec(
                64, 9922, 1700001000,
                stratified_boards=True, include_masked=True, include_future=False,
            )
        )
        self.norm = FluteFeedNormService(FeedNormConfig(2))
        self.packer = MixedBatchPackingService(StratumPackingPolicy(2))

    def test_packs_partition_all_items_by_canonical_strata(self) -> None:
        ing = _ingest(self.records)
        result = self.packer.pack(ing.items, self.norm, stratum_index=ing.stratum_index)
        # 4 thickness tiers x 2 moisture tiers.
        self.assertEqual(len(result.stratum_keys), 8)
        self.assertEqual(
            result.total_active + result.total_masked,
            sum(len(pack.items) for pack in result.packs),
        )
        self.assertEqual(result.total_active, ing.active_count)
        self.assertEqual(result.total_masked, ing.masked_count)

    def test_masked_rows_keep_zero_contribution_inside_strata(self) -> None:
        ing = _ingest(self.records)
        result = self.packer.pack(ing.items, self.norm, stratum_index=ing.stratum_index)
        masked_in_packs = sum(
            1 for pack in result.packs for it in pack.items if not it.active_mask
        )
        self.assertEqual(masked_in_packs, ing.masked_count)
        for pack in result.packs:
            for item in pack.items:
                if not item.active_mask:
                    self.assertEqual(item.chipload_mm, 0.0)
                    self.assertEqual(item.raw_rank_score, 0.0)

    def test_per_stratum_stats_match_standalone_whole_batch(self) -> None:
        ing = _ingest(self.records)
        result = self.packer.pack(ing.items, self.norm, stratum_index=ing.stratum_index)
        for stratum_key in result.stratum_keys:
            standalone_items = [
                it for it in ing.items
                if ing.stratum_index.stratum_key(it.candidate_id) == stratum_key
            ]
            standalone_stats = self.norm.compute_species_stats(standalone_items)
            packed_stats = result.stratum_stats[stratum_key]
            self.assertEqual(set(packed_stats.keys()), set(standalone_stats.keys()))
            for species, stats in packed_stats.items():
                ref = standalone_stats[species]
                self.assertEqual(stats.active_count, ref.active_count)
                self.assertEqual(stats.rpm_anchor, ref.rpm_anchor)
                self.assertEqual(stats.rpm_sum_delta, ref.rpm_sum_delta)
                self.assertEqual(stats.chipload_sum_sq_delta, ref.chipload_sum_sq_delta)
                self.assertEqual(stats.mean_rpm, ref.mean_rpm)
                self.assertEqual(stats.std_chipload, ref.std_chipload)

    def test_merge_packing_stats_is_associative(self) -> None:
        ing = _ingest(self.records)
        half = len(ing.items) // 2
        left = self.packer.pack(ing.items[:half], self.norm, ing.stratum_index)
        right = self.packer.pack(ing.items[half:], self.norm, ing.stratum_index)
        full = self.packer.pack(ing.items, self.norm, ing.stratum_index)
        merged = self.packer.merge_packing_stats(
            self.norm, left.stratum_stats, right.stratum_stats
        )
        for stratum_key, stats_map in merged.items():
            for species, stats in stats_map.items():
                ref = full.stratum_stats[stratum_key][species]
                self.assertEqual(stats.rpm_sum_delta, ref.rpm_sum_delta)
                self.assertEqual(stats.chipload_sum_delta, ref.chipload_sum_delta)
                self.assertEqual(stats.active_count, ref.active_count)

    def test_policy_validation(self) -> None:
        with self.assertRaises(ValueError):
            self.packer.update_policy(StratumPackingPolicy(0))
        with self.assertRaises(ValueError):
            self.packer.update_policy(
                StratumPackingPolicy(2, min_profiles_per_bucket=0)
            )

    def test_unstratified_boards_fall_back_to_single_bucket(self) -> None:
        plain = self.probe.generate_synthetic_batch(
            SyntheticBatchSpec(16, 4001, 1700001000, stratified_boards=False)
        )
        ing = _ingest(plain)
        self.assertEqual(len(ing.stratum_index.stratum_by_id), 0)
        result = self.packer.pack(ing.items, self.norm, stratum_index=ing.stratum_index)
        self.assertEqual(result.stratum_keys, ("unstratified",))


if __name__ == "__main__":
    unittest.main()
