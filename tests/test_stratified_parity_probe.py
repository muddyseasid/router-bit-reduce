"""Unit tests for stratified (thickness/moisture) parity and the v1 skew fix."""

from __future__ import annotations

import unittest

from router_bit_reduce.cutter_parity_probe.models import SyntheticBatchSpec
from router_bit_reduce.cutter_parity_probe.service import CutterParityProbeService
from router_bit_reduce.cutter_rank_reduce.models import RankWeightVector
from router_bit_reduce.cutter_rank_reduce.service import CutterRankReduceService
from router_bit_reduce.flute_feed_norm.models import FeedNormConfig
from router_bit_reduce.flute_feed_norm.service import FluteFeedNormService
from router_bit_reduce.timber_spec_ingest.models import IngestBatchPolicy
from router_bit_reduce.timber_spec_ingest.service import TimberSpecIngestService


class TestStratifiedParityProbe(unittest.TestCase):
    """Verify v2 stratum rankings equal independent batches and fix v1 skew."""

    def setUp(self) -> None:
        self.probe = CutterParityProbeService()
        self.wm = 1700001000
        self.records = self.probe.generate_synthetic_batch(
            SyntheticBatchSpec(
                item_count=96, seed=9922, watermark_ts=self.wm,
                stratified_boards=True, include_masked=True, include_future=False,
            )
        )

    def test_every_stratum_matches_standalone_whole_batch(self) -> None:
        report = self.probe.verify_stratified_parity(
            self.records, rule_version=2, watermark_ts=self.wm
        )
        self.assertTrue(report.all_passed)
        self.assertEqual(len(report.stratum_keys), 8)
        for stratum_key, (order_and_digest, digest_ok, max_delta) in report.stratum_results.items():
            self.assertTrue(order_and_digest, stratum_key)
            self.assertTrue(digest_ok, stratum_key)
            self.assertEqual(max_delta, 0.0, stratum_key)

    def test_stratification_is_deterministic_across_seed_runs(self) -> None:
        first = self.probe.verify_stratified_parity(self.records, 2, self.wm)
        second = self.probe.verify_stratified_parity(self.records, 2, self.wm)
        self.assertEqual(first.stratum_results, second.stratum_results)

    def test_v1_pooled_pipeline_ranks_thick_stratum_differently_than_standalone(self) -> None:
        """Demonstrates the reported defect: pooled normalization skews thick boards."""
        ingest = TimberSpecIngestService(IngestBatchPolicy(1, self.wm))
        norm = FluteFeedNormService(FeedNormConfig(1))
        reducer = CutterRankReduceService(RankWeightVector(1))

        ingested = ingest.ingest(self.records)
        pooled = reducer.finalize_ranking(
            reducer.reduce_shard(norm.normalize(ingested.items).features, "pooled")
        )
        thick_key = next(
            key for key in ingested.stratum_index.stratum_by_id.values()
            if key.startswith("thickness_t3")
        )
        thick_items = [
            it for it in ingested.items
            if ingested.stratum_index.stratum_key(it.candidate_id) == thick_key
        ]
        standalone_stats = norm.compute_species_stats(thick_items)
        standalone = reducer.finalize_ranking(
            reducer.reduce_shard(
                norm.normalize(thick_items, shared_stats=standalone_stats).features,
                "standalone",
            )
        )

        def top_profile(ranking, species):
            for entry in ranking.ranked_entries:
                if entry.species_code == species:
                    return entry.cutter_profile
            return None

        species = sorted({it.species_code for it in thick_items})[0]
        pooled_top = top_profile(pooled, species)
        standalone_top = top_profile(standalone, species)
        # The v2/standalone preferred cutter differs from the skewed v1 pooled
        # ranking for at least one thick-stratum species (the reported bug).
        self.assertNotEqual(pooled_top, standalone_top)

    def test_unstratified_batch_has_empty_sidecar_index(self) -> None:
        plain = self.probe.generate_synthetic_batch(
            SyntheticBatchSpec(24, 3001, self.wm, stratified_boards=False)
        )
        ingested = TimberSpecIngestService(IngestBatchPolicy(1, self.wm)).ingest(plain)
        self.assertEqual(ingested.stratum_index.stratum_by_id, {})
        self.assertEqual(ingested.stratum_counts, {})


if __name__ == "__main__":
    unittest.main()
