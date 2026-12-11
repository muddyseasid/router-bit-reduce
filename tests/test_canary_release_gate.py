"""Unit tests for the canary shadow release arbitration gate."""

from __future__ import annotations

import unittest

from router_bit_reduce.canary_release_gate.models import (
    ReleaseGateConfig,
    StratumCoverage,
)
from router_bit_reduce.canary_release_gate.service import CanaryReleaseGateService
from router_bit_reduce.cutter_rank_reduce.models import RankedCutterScore


def _entry(species: str, profile: str, position: int, score: float) -> RankedCutterScore:
    return RankedCutterScore(
        species_code=species, cutter_profile=profile, rank_position=position,
        active_count=4, mean_composite_score=score, mean_raw_score=score,
        mean_chipload_delta=0.1, mean_rpm_z=0.2,
        mean_density_ratio=1.0, mean_helix_factor=0.5,
    )


class TestCanaryReleaseGate(unittest.TestCase):
    """Verify coverage gating, parity comparison, and release rationale."""

    def setUp(self) -> None:
        self.gate = CanaryReleaseGateService(
            ReleaseGateConfig(9001, min_profiles_per_bucket=2, min_active_per_stratum=4)
        )

    def test_coverage_releases_fully_covered_stratum(self) -> None:
        coverage = self.gate.evaluate_coverage(
            "thickness_t3|dry", 6,
            {"OAK": ("a_profile", "b_profile"), "MAPLE": ("a_profile", "c_profile")},
        )
        self.assertTrue(coverage.meets_min_active)
        self.assertTrue(coverage.releasable)
        self.assertEqual(coverage.blocked_buckets, ())

    def test_coverage_holds_when_too_few_distinct_profiles(self) -> None:
        coverage = self.gate.evaluate_coverage(
            "thickness_t0|wet", 8, {"OAK": ("only_profile",)}
        )
        self.assertFalse(coverage.releasable)
        reasons = [item[1] for item in coverage.blocked_buckets]
        self.assertIn("insufficient_distinct_profiles", reasons)

    def test_coverage_holds_below_minimum_active_samples(self) -> None:
        coverage = self.gate.evaluate_coverage(
            "thickness_t1|dry", 2, {"OAK": ("a_profile", "b_profile")}
        )
        self.assertFalse(coverage.meets_min_active)
        self.assertFalse(coverage.releasable)

    def test_parity_detects_rank_order_and_score_drift(self) -> None:
        canary = [_entry("OAK", "a_profile", 1, 2.0), _entry("OAK", "b_profile", 2, 1.0)]
        same = [_entry("OAK", "a_profile", 1, 2.0), _entry("OAK", "b_profile", 2, 1.0)]
        ok, mismatches = self.gate.check_stratum_parity(canary, same)
        self.assertTrue(ok)
        self.assertEqual(mismatches, ())

        reordered = [_entry("OAK", "b_profile", 1, 2.0), _entry("OAK", "a_profile", 2, 1.0)]
        ok, mismatches = self.gate.check_stratum_parity(canary, reordered)
        self.assertFalse(ok)
        self.assertIn("rank_order_mismatch", mismatches)

        drifted = [_entry("OAK", "a_profile", 1, 2.5), _entry("OAK", "b_profile", 2, 1.0)]
        ok, mismatches = self.gate.check_stratum_parity(canary, drifted)
        self.assertFalse(ok)
        self.assertTrue(any(m.startswith("score_drift") for m in mismatches))

    def test_decide_distinguish_hold_partial_and_full_release(self) -> None:
        ready = StratumCoverage(
            "s1", 6, 2, {"OAK::s1": 2}, ("OAK::s1",), (), True, True
        )
        blocked = StratumCoverage(
            "s2", 1, 1, {"OAK::s2": 1}, (),
            (("OAK::s2", "insufficient_distinct_profiles"),), False, False,
        )
        decision = self.gate.decide({"s1": ready, "s2": blocked}, {})
        self.assertEqual(decision.decision, "PARTIAL_RELEASE")
        self.assertEqual(decision.releasable_strata, ("s1",))
        self.assertEqual(decision.blocked_strata, ("s2",))
        self.assertTrue(decision.parity_passed)
        self.assertTrue(any("released" in r for r in decision.reasons))
        self.assertTrue(any("held" in r for r in decision.reasons))

        hold = self.gate.decide({"s2": blocked}, {})
        self.assertEqual(hold.decision, "HOLD_ALL")

        full = self.gate.decide({"s1": ready}, {})
        self.assertEqual(full.decision, "RELEASE_ALL")

    def test_parity_mismatch_forces_hold_even_with_full_coverage(self) -> None:
        ready = StratumCoverage(
            "s1", 6, 2, {"OAK::s1": 2}, ("OAK::s1",), (), True, True
        )
        decision = self.gate.decide({"s1": ready}, {"s1": ("rank_order_mismatch",)})
        self.assertEqual(decision.decision, "HOLD_ALL")
        self.assertFalse(decision.parity_passed)
        self.assertIn("s1", decision.blocked_strata)

    def test_config_validation(self) -> None:
        with self.assertRaises(ValueError):
            self.gate.update_config(ReleaseGateConfig(0))
        with self.assertRaises(ValueError):
            self.gate.update_config(ReleaseGateConfig(9001, min_active_per_stratum=0))


if __name__ == "__main__":
    unittest.main()
