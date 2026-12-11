"""Integration tests for canary shadow isolation, release, cutover and rollback."""

from __future__ import annotations

import json
import threading
import unittest
from dataclasses import asdict

from router_bit_reduce.cutter_parity_probe.models import SyntheticBatchSpec
from router_bit_reduce.cutter_parity_probe.service import CutterParityProbeService
from router_bit_reduce.engine import RouterBitAlignmentEngine
from router_bit_reduce.http_api import ToolingApiRouter
from router_bit_reduce.tooling_snap_wal.models import (
    ToolingRuleSpec,
    VersionConflictError,
)


class TestCanaryEngineIntegration(unittest.TestCase):
    """Verify the canary lane never mutates live production leaderboards."""

    def setUp(self) -> None:
        self.probe = CutterParityProbeService()
        self.wm = 1700001000

    def _batch(self, seed: int, count: int = 48):
        return self.probe.generate_synthetic_batch(
            SyntheticBatchSpec(
                count, seed, self.wm,
                stratified_boards=True, include_masked=True, include_future=False,
            )
        )

    def test_canary_observation_leaves_live_digest_identical(self) -> None:
        reference = RouterBitAlignmentEngine(":memory:")
        canary_engine = RouterBitAlignmentEngine(":memory:")
        canary_engine.enable_canary()
        try:
            for idx, seed in enumerate((5001, 5002, 5003)):
                records = self._batch(seed, 48)
                ref_digest = reference.submit_match_batch(f"b{idx}", records)["ranking_digest"]
                canary_response = canary_engine.submit_match_batch(f"b{idx}", records)
                self.assertEqual(ref_digest, canary_response["ranking_digest"])
                self.assertIn("canary", canary_response)
                self.assertEqual(
                    canary_response["canary"]["live_ranking_unchanged_digest"], ref_digest
                )
            # Replay stays idempotent and live digest stable.
            records = self._batch(5002, 48)
            replay = canary_engine.submit_match_batch("b1", records)
            self.assertTrue(replay["replayed"])
            self.assertEqual(
                replay["ranking_digest"],
                reference.submit_match_batch("b1", records)["ranking_digest"],
            )
        finally:
            reference.close()
            canary_engine.close()

    def test_release_decision_includes_explicit_rationale(self) -> None:
        engine = RouterBitAlignmentEngine(":memory:")
        engine.enable_canary()
        try:
            engine.submit_match_batch("s1", self._batch(6001, 64))
            engine.submit_match_batch("s2", self._batch(6002, 64))
            reference = engine.collect_canary_reference_records()
            decision = engine.evaluate_canary_release(reference)
            self.assertTrue(decision.parity_passed)
            self.assertEqual(decision.parity_mismatches, ())
            self.assertTrue(len(decision.reasons) >= 1)
            self.assertTrue(all(stratum in decision.stratum_coverage
                                for stratum in engine.canary.stratum_keys))

            # Coverage-only path explicitly flags missing parity evidence.
            coverage_only = engine.evaluate_canary_release(None)
            self.assertFalse(coverage_only.parity_passed)
            self.assertTrue(
                any("parity evidence not provided" in r for r in coverage_only.reasons)
            )
        finally:
            engine.close()

    def test_promotion_gate_blocks_hold_all_without_force(self) -> None:
        engine = RouterBitAlignmentEngine(":memory:")
        engine.enable_canary()
        try:
            engine.submit_match_batch("tiny", self._batch(7001, 8))
            reference = engine.collect_canary_reference_records()
            result = engine.promote_canary(
                ToolingRuleSpec(2, "v2", self.wm + 100),
                expected_active_version=1, parity_records=reference,
            )
            self.assertFalse(result["promoted"])
            self.assertEqual(engine.active_rule.version, 1)
            # Forced promotion is allowed and explicitly records the decision.
            forced = engine.promote_canary(
                ToolingRuleSpec(2, "v2", self.wm + 100),
                expected_active_version=1, parity_records=reference, force=True,
            )
            self.assertTrue(forced["promoted"])
            self.assertEqual(engine.active_rule.version, 2)
        finally:
            engine.close()

    def test_promote_and_rollback_reproduces_original_leaderboard(self) -> None:
        engine = RouterBitAlignmentEngine(":memory:")
        engine.enable_canary()
        try:
            engine.submit_match_batch("p1", self._batch(8001, 64))
            engine.submit_match_batch("p2", self._batch(8002, 64))
            reference = engine.collect_canary_reference_records()
            pre_digest = engine.get_state_summary()["ranking_digest"]

            promotion = engine.promote_canary(
                ToolingRuleSpec(2, "stratum-v2", self.wm + 500),
                expected_active_version=1, parity_records=reference,
            )
            self.assertTrue(promotion["promoted"])
            self.assertEqual(promotion["pre_promotion_live_digest"], pre_digest)

            rollback = engine.rollback_after_promotion(
                target_version=1, expected_active_version=2
            )
            self.assertTrue(rollback["exact_original_leaderboard_restored"])
            self.assertEqual(rollback["ranking_digest"], pre_digest)
            self.assertEqual(engine.active_rule.version, 1)
        finally:
            engine.close()

    def test_rollback_stale_expected_version_raises_conflict(self) -> None:
        engine = RouterBitAlignmentEngine(":memory:")
        engine.enable_canary()
        try:
            engine.submit_match_batch("q1", self._batch(8101, 64))
            reference = engine.collect_canary_reference_records()
            engine.promote_canary(
                ToolingRuleSpec(2, "v2", self.wm + 500),
                expected_active_version=1, parity_records=reference, force=True,
            )
            with self.assertRaises(VersionConflictError):
                engine.rollback_after_promotion(1, expected_active_version=99)
        finally:
            engine.close()

    def test_disable_canary_keeps_production_state(self) -> None:
        engine = RouterBitAlignmentEngine(":memory:")
        engine.enable_canary()
        try:
            engine.submit_match_batch("d1", self._batch(8201, 40))
            digest_with = engine.get_state_summary()["ranking_digest"]
            status = engine.disable_canary()
            self.assertFalse(status["canary_enabled"])
            self.assertIsNone(engine.canary)
            after = engine.submit_match_batch("d2", self._batch(8202, 40))
            self.assertNotIn("canary", after)
        finally:
            engine.close()


class TestCanaryConcurrencyAndReferenceCache(unittest.TestCase):
    """Verify thread-safe shadow ingestion and bounded parity reference cache."""

    def setUp(self) -> None:
        self.probe = CutterParityProbeService()
        self.wm = 1700001000

    def _batch(self, seed: int, count: int = 24):
        return self.probe.generate_synthetic_batch(
            SyntheticBatchSpec(
                count, seed, self.wm,
                stratified_boards=True, include_masked=True, include_future=False,
            )
        )

    def test_concurrent_submissions_keep_stratum_parity(self) -> None:
        engine = RouterBitAlignmentEngine(":memory:")
        engine.enable_canary()
        errors: list[str] = []

        def worker(tid: int) -> None:
            try:
                for i in range(4):
                    engine.submit_match_batch(
                        f"t{tid}-{i}", self._batch(2000 + tid * 100 + i)
                    )
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(repr(exc))

        threads = [threading.Thread(target=worker, args=(t,)) for t in range(5)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        reference = engine.collect_canary_reference_records()
        self.assertEqual(engine.get_canary_status()["reference_evictions"], 0)
        for stratum_key in engine.canary.stratum_keys:
            ok, mismatches = engine.canary.verify_stratum_parity(reference, stratum_key)
            self.assertTrue(ok, f"{stratum_key}: {mismatches}")
        decision = engine.evaluate_canary_release(reference)
        self.assertTrue(decision.parity_passed)
        engine.close()

    def test_reference_cache_eviction_is_counted_and_bounded(self) -> None:
        engine = RouterBitAlignmentEngine(":memory:")
        engine.enable_canary(reference_commit_limit=3)
        try:
            for idx in range(5):
                engine.submit_match_batch(f"e{idx}", self._batch(3000 + idx, 16))
            status = engine.get_canary_status()
            self.assertEqual(status["reference_commit_cached"], 3)
            self.assertEqual(status["reference_evictions"], 2)
            self.assertEqual(status["reference_commit_limit"], 3)
        finally:
            engine.close()

    def test_invalid_reference_limit_rejected(self) -> None:
        engine = RouterBitAlignmentEngine(":memory:")
        try:
            with self.assertRaises(ValueError):
                engine.enable_canary(reference_commit_limit=0)
        finally:
            engine.close()


class TestCanaryHttpApi(unittest.TestCase):
    """Exercise canary lifecycle through the in-process HTTP router."""

    def setUp(self) -> None:
        self.probe = CutterParityProbeService()
        self.engine = RouterBitAlignmentEngine(":memory:")
        self.router = ToolingApiRouter(self.engine)
        self.wm = 1700001000

    def tearDown(self) -> None:
        self.engine.close()

    def _records_body(self, seed: int, count: int = 48):
        records = [
            asdict(r) for r in self.probe.generate_synthetic_batch(
                SyntheticBatchSpec(
                    count, seed, self.wm,
                    stratified_boards=True, include_masked=True, include_future=False,
                )
            )
        ]
        return json.dumps({"commit_key": f"http-{seed}", "records": records}).encode("utf-8")

    def test_canary_routes_registered(self) -> None:
        status, payload = self.router.dispatch("GET", "/routes")
        self.assertEqual(status, 200)
        paths = {route["path"] for route in payload["routes"]}
        for expected in (
            "/api/v1/tooling/canary/enable",
            "/api/v1/tooling/canary/status",
            "/api/v1/tooling/canary/release",
            "/api/v1/tooling/canary/promote",
            "/api/v1/tooling/canary/disable",
        ):
            self.assertIn(expected, paths)

    def test_canary_enable_status_release_and_promote_flow(self) -> None:
        s_enable, p_enable = self.router.dispatch(
            "POST", "/api/v1/tooling/canary/enable", b"{}"
        )
        self.assertEqual(s_enable, 200)
        self.assertTrue(p_enable["canary_enabled"])

        self.router.dispatch("POST", "/api/v1/tooling/matches", self._records_body(9001, 64))
        self.router.dispatch("POST", "/api/v1/tooling/matches", self._records_body(9002, 64))

        s_status, p_status = self.router.dispatch(
            "GET", "/api/v1/tooling/canary/status"
        )
        self.assertEqual(s_status, 200)
        self.assertEqual(len(p_status["observed_strata"]), 8)

        s_release, p_release = self.router.dispatch(
            "POST", "/api/v1/tooling/canary/release", b"{}"
        )
        self.assertEqual(s_release, 200)
        self.assertIn(p_release["decision"], {"RELEASE_ALL", "PARTIAL_RELEASE"})
        self.assertTrue(p_release["parity_passed"])

        promote_body = json.dumps(
            {
                "expected_active_version": 1,
                "rule": {"version": 2, "rule_name": "stratum-v2", "watermark_ts": self.wm + 500},
            }
        ).encode("utf-8")
        s_promote, p_promote = self.router.dispatch(
            "POST", "/api/v1/tooling/canary/promote", promote_body
        )
        self.assertEqual(s_promote, 200)
        self.assertTrue(p_promote["promoted"])

        s_disable, p_disable = self.router.dispatch(
            "POST", "/api/v1/tooling/canary/disable", b"{}"
        )
        self.assertEqual(s_disable, 200)
        self.assertFalse(p_disable["canary_enabled"])

    def test_release_without_enabled_canary_returns_bad_request(self) -> None:
        status, payload = self.router.dispatch(
            "POST", "/api/v1/tooling/canary/release", b"{}"
        )
        self.assertEqual(status, 400)
        self.assertEqual(payload["error"], "canary_disabled")


if __name__ == "__main__":
    unittest.main()
