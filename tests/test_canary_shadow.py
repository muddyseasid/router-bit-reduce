"""Unit tests for the isolated dual-version canary shadow execution lane."""

from __future__ import annotations

import unittest

from router_bit_reduce.canary_shadow.service import CanaryShadowService
from router_bit_reduce.cutter_parity_probe.models import SyntheticBatchSpec
from router_bit_reduce.cutter_parity_probe.service import CutterParityProbeService
from router_bit_reduce.tooling_snap_wal.models import ToolingRuleSpec


SHADOW_RULE = ToolingRuleSpec(9001, "canary-v2", 1700001000)


class TestCanaryShadow(unittest.TestCase):
    """Verify streaming/standalone stratum parity, isolation, and idempotency."""

    def setUp(self) -> None:
        self.probe = CutterParityProbeService()
        self.wm = 1700001000
        self.canary = CanaryShadowService(SHADOW_RULE)

    def tearDown(self) -> None:
        self.canary.close()

    def _batch(self, seed: int, count: int = 48):
        return self.probe.generate_synthetic_batch(
            SyntheticBatchSpec(
                count, seed, self.wm,
                stratified_boards=True, include_masked=True, include_future=False,
            )
        )

    def test_streaming_strata_match_standalone_whole_batches(self) -> None:
        all_records = []
        for seed in (6001, 6002, 6003):
            batch = self._batch(seed)
            all_records.extend(batch)
            self.canary.ingest_batch(f"k{seed}", batch)

        for stratum_key in self.canary.stratum_keys:
            ok, mismatches = self.canary.verify_stratum_parity(all_records, stratum_key)
            self.assertTrue(ok, f"{stratum_key} parity failed: {mismatches}")
            streaming = self.canary.get_stratum_ranking(stratum_key)
            standalone = self.canary.run_standalone_stratum(all_records, stratum_key)
            self.assertEqual(
                streaming.ranking_digest, standalone.ranking_digest, stratum_key
            )

    def test_arrival_partition_does_not_change_final_stratum_digest(self) -> None:
        records = self._batch(7101, count=64)
        # One-shot whole batch.
        one_shot = CanaryShadowService(SHADOW_RULE)
        one_shot.ingest_batch("whole", records)
        whole_digests = {
            k: one_shot.get_stratum_ranking(k).ranking_digest
            for k in one_shot.stratum_keys
        }
        # Micro-batch partitioned arrival.
        for idx in range(0, len(records), 8):
            self.canary.ingest_batch(
                f"micro{idx}", records[idx:idx + 8]
            )
        for stratum_key, digest in whole_digests.items():
            self.assertEqual(
                self.canary.get_stratum_ranking(stratum_key).ranking_digest,
                digest, stratum_key,
            )
        one_shot.close()

    def test_shadow_weights_remain_frozen_baseline(self) -> None:
        before = self.canary.weights
        for seed in (6101, 6102):
            self.canary.ingest_batch(f"k{seed}", self._batch(seed, 32))
        self.assertEqual(self.canary.weights, before)
        self.assertEqual(self.canary.weights.rule_version, SHADOW_RULE.version)

    def test_idempotent_replay_does_not_double_count(self) -> None:
        batch = self._batch(6201, 40)
        first = self.canary.ingest_batch("dup", batch)
        digests_first = dict(first.stratum_rank_digests)
        replay = self.canary.ingest_batch("dup", batch)
        self.assertTrue(replay.replayed)
        self.assertEqual(replay.stratum_rank_digests, digests_first)
        for stratum_key in self.canary.stratum_keys:
            state = self.canary.get_stratum_state(stratum_key)
            standalone = self.canary.run_standalone_stratum(batch, stratum_key)
            self.assertEqual(state.ranking.ranking_digest, standalone.ranking_digest)

    def test_masked_records_contribute_zero_in_shadow(self) -> None:
        batch = self._batch(6301, 32)
        self.canary.ingest_batch("masked", batch)
        total_masked = sum(
            self.canary.get_stratum_state(k).masked_count for k in self.canary.stratum_keys
        )
        self.assertGreater(total_masked, 0)
        # Masked rows never create active ranked buckets.
        for key in self.canary.stratum_keys:
            for entry in self.canary.get_stratum_ranking(key).ranked_entries:
                self.assertGreaterEqual(entry.active_count, 1)

    def test_release_coverage_reflects_observed_profiles(self) -> None:
        self.canary.ingest_batch("cov", self._batch(6401, 64))
        coverage = self.canary.build_coverage()
        self.assertEqual(set(coverage.keys()), set(self.canary.stratum_keys))
        decision = self.canary.decide_release()
        self.assertIn(decision.decision, {"RELEASE_ALL", "PARTIAL_RELEASE", "HOLD_ALL"})
        self.assertTrue(all(isinstance(reason, str) and reason for reason in decision.reasons))


if __name__ == "__main__":
    unittest.main()
