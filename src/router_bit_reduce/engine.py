"""End-to-end CNC router-bit alignment orchestration engine."""

from __future__ import annotations

import json
import threading
from dataclasses import asdict
from typing import Dict, Iterable, List, Optional, Sequence

from router_bit_reduce.canary_release_gate.models import (
    ReleaseGateConfig,
    ReleaseGateDecision,
)
from router_bit_reduce.canary_shadow.models import CanaryShadowReport
from router_bit_reduce.canary_shadow.service import CanaryShadowService
from router_bit_reduce.chipload_grad_step.models import GradStepConfig
from router_bit_reduce.chipload_grad_step.service import ChiploadGradStepService
from router_bit_reduce.cutter_parity_probe.models import (
    BenchmarkResult,
    ParityProbeReport,
    SyntheticBatchSpec,
)
from router_bit_reduce.cutter_parity_probe.service import CutterParityProbeService
from router_bit_reduce.cutter_rank_reduce.models import (
    RankReductionResult,
    RankWeightVector,
    ShardAccumulatorState,
)
from router_bit_reduce.cutter_rank_reduce.service import CutterRankReduceService
from router_bit_reduce.flute_feed_norm.models import FeedNormConfig
from router_bit_reduce.flute_feed_norm.service import FluteFeedNormService
from router_bit_reduce.mixed_batch_packing.models import StratumPackingPolicy
from router_bit_reduce.tearout_risk_gate.models import TearoutGateConfig, TearoutGateReport
from router_bit_reduce.tearout_risk_gate.service import TearoutRiskGateService
from router_bit_reduce.timber_spec_ingest.models import (
    CutterCandidateRecord,
    IngestBatchPolicy,
)
from router_bit_reduce.timber_spec_ingest.service import TimberSpecIngestService
from router_bit_reduce.tooling_snap_wal.models import (
    ChiploadSnapshotRecord,
    ToolingRuleSpec,
)
from router_bit_reduce.tooling_snap_wal.service import ToolingSnapWalService

DEFAULT_RULE = ToolingRuleSpec(1, "hardwood-baseline-v1", 1700001000, 0.18, 1.5, 2.6, 0.04, True)
DEFAULT_SHADOW_RULE = ToolingRuleSpec(
    9001, "hardwood-stratum-canary-v2", 1700001000, 0.18, 1.5, 2.6, 0.04, True
)


class RouterBitAlignmentEngine:
    """Coordinates all seven domain services with strict rule-version propagation."""

    def __init__(self, db_path: str = ":memory:", initial_rule: ToolingRuleSpec | None = None) -> None:
        self._lock = threading.RLock()
        self._wal = ToolingSnapWalService(db_path=db_path)
        self._active_rule = self._wal.ensure_default_rule(initial_rule or DEFAULT_RULE)
        r = self._active_rule
        init_w = RankWeightVector(rule_version=r.version)

        self._ingest = TimberSpecIngestService(IngestBatchPolicy(r.version, r.watermark_ts))
        self._norm = FluteFeedNormService(FeedNormConfig(r.version, r.target_chipload_mm))
        self._reduce = CutterRankReduceService(init_w)
        self._grad = ChiploadGradStepService(
            GradStepConfig(r.version, r.lr_base, max_grad_norm=r.max_grad_norm), init_w
        )
        self._gate = TearoutRiskGateService(TearoutGateConfig(r.version, r.tearout_limit))
        self._probe = CutterParityProbeService()

        self._accum_state: ShardAccumulatorState = self._reduce.empty_state("live-root")
        self._last_rank: RankReductionResult = self._reduce.finalize_ranking(self._accum_state)
        self._last_gate: TearoutGateReport = self._gate.evaluate(self._last_rank.ranked_entries)
        self._last_snapshot: Optional[ChiploadSnapshotRecord] = None
        self._restore_from_wal_snapshot(r.version)

        # Optional dual-version canary (v2 stratum-aware) shadow lane. While a
        # canary is attached it observes every batch but never mutates the live
        # production accumulators, weights, gate history or WAL snapshots.
        self._canary: Optional[CanaryShadowService] = None
        self._last_canary_report: Optional[CanaryShadowReport] = None
        self._last_live_digest_before_promotion: Optional[str] = None
        # Bounded cache of parsed records per commit, used only as the
        # independent-batch reference for canary release parity arbitration.
        # Sized to retain a full production trial window; eviction is FIFO and
        # exposed in the canary status so a parity check never silently uses a
        # truncated reference.
        self._canary_reference_records: Dict[str, List[CutterCandidateRecord]] = {}
        self._canary_reference_limit = 256
        self._canary_reference_evictions = 0

    def _restore_from_wal_snapshot(self, rule_version: int) -> None:
        snap = self._wal.get_latest_snapshot(rule_version)
        self._last_snapshot = snap
        if snap is None:
            return
        self._propagate_rule(self._active_rule, restored_weights=snap.weights, step_index=snap.seq_no)
        self._accum_state = (
            self._reduce.deserialize_state(snap.accumulator_payload)
            if snap.accumulator_payload
            else self._reduce.empty_state("live-root")
        )
        self._refresh_views()

    def _refresh_views(self) -> None:
        self._last_rank = self._reduce.finalize_ranking(self._accum_state)
        self._last_gate = self._gate.evaluate(self._last_rank.ranked_entries)

    def _propagate_rule(
        self, rule: ToolingRuleSpec, restored_weights: RankWeightVector | None = None, step_index: int = 0
    ) -> None:
        """Propagate active ToolingRuleSpec across all downstream stateful services."""
        self._active_rule = rule
        weights = restored_weights or RankWeightVector(rule_version=rule.version)
        self._ingest.update_policy(IngestBatchPolicy(rule.version, rule.watermark_ts))
        self._norm.update_config(FeedNormConfig(rule.version, rule.target_chipload_mm))
        self._reduce.update_weights(weights)
        self._grad.switch_version(
            GradStepConfig(rule.version, rule.lr_base, max_grad_norm=rule.max_grad_norm),
            restored_weights=weights,
            step_index=step_index,
        )
        self._gate.update_config(TearoutGateConfig(rule.version, rule.tearout_limit))

    def close(self) -> None:
        with self._lock:
            if self._canary is not None:
                self._canary.close()
            self._wal.close()

    @property
    def active_rule(self) -> ToolingRuleSpec:
        return self._active_rule

    def parse_records(self, raw_items: Iterable[Dict[str, object]]) -> List[CutterCandidateRecord]:
        return [self._ingest.parse_record(item) for item in raw_items]

    def submit_match_batch(
        self, commit_key: str, records: Sequence[CutterCandidateRecord], apply_grad_step: bool = True
    ) -> Dict[str, object]:
        """Ingest, normalize, reduce, gate, and durably checkpoint a candidate batch."""
        with self._lock:
            ing = self._ingest.ingest(records)
            norm = self._norm.normalize(ing.items)
            batch_shard = self._reduce.reduce_shard(norm.features, f"commit-{commit_key}")
            receipt = self._wal.register_commit(
                commit_key, self._active_rule.version, ing.total_input, ing.active_count,
                ing.canonical_digest, self._reduce.serialize_state(batch_shard),
            )
            ingest_summary = {
                "total_input": ing.total_input, "active_count": ing.active_count,
                "masked_count": ing.masked_count, "future_gated_count": ing.future_gated_count,
            }
            if receipt.replayed:
                return self._build_batch_response(commit_key, True, ingest_summary, False)

            self._accum_state = self._reduce.merge_shards([self._accum_state, batch_shard], "live-root")
            self._grad.accumulate_microbatch(norm.features)
            grad_clipped = False
            if apply_grad_step:
                step_rep = self._grad.apply_step()
                grad_clipped = step_rep.was_clipped
                self._reduce.update_weights(step_rep.updated_weights)

            self._refresh_views()
            expected_seq = self._last_snapshot.seq_no if self._last_snapshot else 0
            self._last_snapshot = self._wal.save_snapshot(
                self._active_rule.version, expected_seq, self._reduce.weights,
                self._reduce.serialize_state(self._accum_state),
                {
                    "commit_key": commit_key, "approved_count": self._last_gate.approved_count,
                    "quarantined_count": self._last_gate.quarantined_count,
                    "mean_tearout_index": self._last_gate.mean_tearout_index,
                    "drift_alert": self._last_gate.drift_alert,
                },
            )
            response = self._build_batch_response(commit_key, False, ingest_summary, grad_clipped)
            # Mirror the batch into the isolated canary lane. The production
            # ranking digest is captured before/after to prove the shadow path
            # has zero effect on the live leaderboard.
            if self._canary is not None:
                live_digest = str(response["ranking_digest"])
                canary_report = self._canary.ingest_batch(
                    commit_key, records,
                    apply_grad_step=apply_grad_step,
                    live_ranking_digest=live_digest,
                )
                self._last_canary_report = canary_report
                self._remember_canary_reference(commit_key, records)
                response["canary"] = self._canary_summary(canary_report)
                assert self._last_rank.ranking_digest == live_digest
            return response

    def _remember_canary_reference(
        self, commit_key: str, records: Sequence[CutterCandidateRecord]
    ) -> None:
        """Bounded FIFO cache of source records for standalone parity checks."""
        if commit_key in self._canary_reference_records:
            return
        if len(self._canary_reference_records) >= self._canary_reference_limit:
            oldest = next(iter(self._canary_reference_records))
            del self._canary_reference_records[oldest]
            self._canary_reference_evictions += 1
        self._canary_reference_records[commit_key] = list(records)

    def collect_canary_reference_records(
        self, commit_keys: Optional[Sequence[str]] = None
    ) -> List[CutterCandidateRecord]:
        """Assemble the independent-batch reference set for release arbitration."""
        if not self._canary_reference_records:
            return []
        keys = list(commit_keys) if commit_keys is not None else list(self._canary_reference_records.keys())
        collected: List[CutterCandidateRecord] = []
        for key in keys:
            collected.extend(self._canary_reference_records.get(key, ()))
        return collected

    def retract_batch(self, commit_key: str, reason: str = "late_shard_fault") -> Dict[str, object]:
        """Retract a committed late batch and apply exact Decimal inverse delta."""
        with self._lock:
            receipt = self._wal.retract_commit(commit_key, reason=reason)
            if not receipt.replayed and receipt.rule_version == self._active_rule.version:
                late_shard = self._reduce.deserialize_state(json.loads(receipt.payload_json))
                self._accum_state = self._reduce.retract_shard(self._accum_state, late_shard, "live-root")
                self._refresh_views()
                expected_seq = self._last_snapshot.seq_no if self._last_snapshot else 0
                self._last_snapshot = self._wal.save_snapshot(
                    self._active_rule.version, expected_seq, self._reduce.weights,
                    self._reduce.serialize_state(self._accum_state),
                    {
                        "retracted_commit_key": commit_key, "reason": reason,
                        "approved_count": self._last_gate.approved_count,
                        "quarantined_count": self._last_gate.quarantined_count,
                    },
                )
            return {
                "commit_key": commit_key, "status": receipt.status, "replayed": receipt.replayed,
                "active_rule_version": self._active_rule.version,
                "total_active": self._accum_state.total_active,
                "state_digest": self._accum_state.state_digest,
                "ranking_digest": self._last_rank.ranking_digest,
            }

    def publish_rule_version(self, new_rule: ToolingRuleSpec, expected_active_version: int) -> Dict[str, object]:
        """Publish and activate a new rule version, isolating prior accumulators."""
        with self._lock:
            published = self._wal.publish_rule(new_rule, expected_active_version)
            self._propagate_rule(published, restored_weights=None, step_index=0)
            self._accum_state = self._reduce.empty_state("live-root")
            self._last_snapshot = None
            self._refresh_views()
            return {
                "active_rule": asdict(published),
                "stale_flushes": self._grad.accumulator.stale_flushes,
                "state_digest": self._accum_state.state_digest,
            }

    def rollback_rule_version(self, target_version: int, expected_active_version: int) -> Dict[str, object]:
        """Roll back to a prior rule version and restore isolated WAL snapshot."""
        with self._lock:
            receipt = self._wal.rollback_to_version(target_version, expected_active_version)
            snap = receipt.restored_snapshot
            self._propagate_rule(
                receipt.active_rule,
                restored_weights=(snap.weights if snap else None),
                step_index=(snap.seq_no if snap else 0),
            )
            self._accum_state = (
                self._reduce.deserialize_state(snap.accumulator_payload)
                if (snap and snap.accumulator_payload)
                else self._reduce.empty_state("live-root")
            )
            self._last_snapshot = snap
            self._refresh_views()
            return {
                "previous_version": receipt.previous_version,
                "active_rule": asdict(receipt.active_rule),
                "restored_snapshot_seq": snap.seq_no if snap else 0,
                "stale_flushes": self._grad.accumulator.stale_flushes,
                "state_digest": self._accum_state.state_digest,
                "ranking_digest": self._last_rank.ranking_digest,
            }

    # ------------------------------------------------------------------ #
    # Dual-version canary (v2 stratum-aware) shadow lane orchestration
    # ------------------------------------------------------------------ #
    def enable_canary(
        self,
        shadow_rule: Optional[ToolingRuleSpec] = None,
        db_path: str = ":memory:",
        packing_policy: Optional[StratumPackingPolicy] = None,
        gate_config: Optional[ReleaseGateConfig] = None,
        reference_commit_limit: int = 256,
    ) -> Dict[str, object]:
        """Start the isolated canary lane; the live v1 leaderboard is untouched."""
        with self._lock:
            if self._canary is not None:
                return self.get_canary_status()
            if reference_commit_limit < 1:
                raise ValueError("reference_commit_limit must be >= 1")
            self._canary_reference_limit = reference_commit_limit
            rule = shadow_rule or ToolingRuleSpec(
                DEFAULT_SHADOW_RULE.version, DEFAULT_SHADOW_RULE.rule_name,
                self._active_rule.watermark_ts, self._active_rule.target_chipload_mm,
                self._active_rule.max_grad_norm, self._active_rule.tearout_limit,
                self._active_rule.lr_base, True,
            )
            self._canary = CanaryShadowService(
                rule, db_path=db_path,
                packing_policy=packing_policy, gate_config=gate_config,
            )
            self._last_canary_report = None
            self._canary_reference_records = {}
            self._canary_reference_evictions = 0
            return self.get_canary_status()

    def disable_canary(self) -> Dict[str, object]:
        """Tear down the canary lane without changing any production state."""
        with self._lock:
            if self._canary is None:
                return {"canary_enabled": False}
            status = self.get_canary_status()
            self._canary.close()
            self._canary = None
            self._last_canary_report = None
            status["canary_enabled"] = False
            return status

    @property
    def canary(self) -> Optional[CanaryShadowService]:
        return self._canary

    def _require_canary(self) -> CanaryShadowService:
        if self._canary is None:
            raise ValueError("canary shadow lane is not enabled")
        return self._canary

    def get_canary_status(self) -> Dict[str, object]:
        with self._lock:
            if self._canary is None:
                return {"canary_enabled": False}
            canary = self._canary
            report = self._last_canary_report
            return {
                "canary_enabled": True,
                "canary_rule_version": canary.shadow_rule.version,
                "canary_rule_name": canary.shadow_rule.rule_name,
                "observed_strata": list(canary.stratum_keys),
                "last_commit_key": report.commit_key if report else None,
                "stratum_rank_digests": dict(report.stratum_rank_digests) if report else {},
                "reference_commit_cached": len(self._canary_reference_records),
                "reference_commit_limit": self._canary_reference_limit,
                "reference_evictions": self._canary_reference_evictions,
                "live_ranking_digest": self._last_rank.ranking_digest,
            }

    def evaluate_canary_release(
        self,
        parity_records: Optional[Sequence[CutterCandidateRecord]] = None,
    ) -> ReleaseGateDecision:
        """Arbitrate canary release; parity is checked when reference records exist.

        ``parity_records`` is the accumulated record set covering every observed
        stratum. When omitted, the gate decides on coverage evidence alone, which
        is explicitly reported so callers never mistake coverage for proven parity.
        """
        with self._lock:
            canary = self._require_canary()
            mismatches: Dict[str, tuple] = {}
            if parity_records is not None:
                for stratum_key in canary.stratum_keys:
                    ok, detail = canary.verify_stratum_parity(parity_records, stratum_key)
                    if not ok:
                        mismatches[stratum_key] = detail
            decision = canary.decide_release(mismatches)
            if parity_records is None:
                # Surface the basis explicitly: no parity evidence was supplied.
                decision = ReleaseGateDecision(
                    canary_rule_version=decision.canary_rule_version,
                    decision=decision.decision,
                    releasable_strata=decision.releasable_strata,
                    blocked_strata=decision.blocked_strata,
                    stratum_coverage=decision.stratum_coverage,
                    parity_passed=False,
                    parity_mismatches=("parity_not_evaluated:no_reference_records",),
                    reasons=decision.reasons + (
                        "release based on coverage only; standalone parity evidence not provided",
                    ),
                )
            return decision

    def promote_canary(
        self,
        new_rule: ToolingRuleSpec,
        expected_active_version: int,
        parity_records: Optional[Sequence[CutterCandidateRecord]] = None,
        force: bool = False,
    ) -> Dict[str, object]:
        """Promote the canary v2 rule to live, gated by the release decision.

        The pre-promotion live ranking digest is captured so a subsequent
        rollback can assert byte-exact reproduction of the original leaderboard.
        """
        with self._lock:
            canary = self._require_canary()
            decision = self.evaluate_canary_release(parity_records)
            if not force and decision.decision == "HOLD_ALL":
                return {
                    "promoted": False,
                    "decision": asdict(decision),
                    "live_ranking_digest": self._last_rank.ranking_digest,
                }
            pre_digest = self._last_rank.ranking_digest
            self._last_live_digest_before_promotion = pre_digest
            published = self.publish_rule_version(new_rule, expected_active_version)
            # The canary lane remains attached for post-cutover observation.
            return {
                "promoted": True,
                "decision": asdict(decision),
                "pre_promotion_live_digest": pre_digest,
                "active_rule": published["active_rule"],
                "state_digest": published["state_digest"],
            }

    def rollback_after_promotion(
        self, target_version: int, expected_active_version: int
    ) -> Dict[str, object]:
        """Roll back a canary cutover and verify the original ranking is reproduced."""
        with self._lock:
            receipt = self.rollback_rule_version(target_version, expected_active_version)
            expected_digest = self._last_live_digest_before_promotion
            exact = (
                expected_digest is not None
                and str(receipt["ranking_digest"]) == expected_digest
            )
            receipt["exact_original_leaderboard_restored"] = bool(exact)
            receipt["expected_digest"] = expected_digest or ""
            return receipt

    @staticmethod
    def _canary_summary(report: CanaryShadowReport) -> Dict[str, object]:
        return {
            "canary_rule_version": report.canary_rule_version,
            "replayed": report.replayed,
            "total_active": report.total_active,
            "total_masked": report.total_masked,
            "stratum_keys": list(report.stratum_keys),
            "stratum_rank_digests": dict(report.stratum_rank_digests),
            "live_ranking_unchanged_digest": report.live_ranking_digest,
        }

    def _build_batch_response(
        self, commit_key: str, replayed: bool, ingest_summary: Dict[str, int], grad_clipped: bool
    ) -> Dict[str, object]:
        return {
            "commit_key": commit_key, "replayed": replayed,
            "rule_version": self._active_rule.version, "watermark_ts": self._active_rule.watermark_ts,
            "ingest": ingest_summary, "grad_clipped": grad_clipped,
            "weights": asdict(self._reduce.weights),
            "approved_count": self._last_gate.approved_count,
            "quarantined_count": self._last_gate.quarantined_count,
            "mean_tearout_index": self._last_gate.mean_tearout_index,
            "drift_alert": self._last_gate.drift_alert,
            "species_weight_sums": self._last_gate.species_weight_sums,
            "approved_rankings": [asdict(e) for e in self._last_gate.approved_entries],
            "quarantined_audits": [asdict(q) for q in self._last_gate.quarantined_audits],
            "ranking_digest": self._last_rank.ranking_digest,
            "snapshot_digest": self._last_snapshot.digest if self._last_snapshot else "",
            "snapshot_seq": self._last_snapshot.seq_no if self._last_snapshot else 0,
        }

    def get_state_summary(self) -> Dict[str, object]:
        with self._lock:
            return {
                "active_rule": asdict(self._active_rule),
                "weights": asdict(self._reduce.weights),
                "total_active": self._accum_state.total_active,
                "total_masked": self._accum_state.total_masked,
                "bucket_count": len(self._accum_state.buckets),
                "state_digest": self._accum_state.state_digest,
                "ranking_digest": self._last_rank.ranking_digest,
                "snapshot_seq": self._last_snapshot.seq_no if self._last_snapshot else 0,
                "snapshot_digest": self._last_snapshot.digest if self._last_snapshot else "",
                "approved_rankings": [asdict(e) for e in self._last_gate.approved_entries],
                "quarantined_count": self._last_gate.quarantined_count,
            }

    def get_audit_report(self, limit: int = 20) -> Dict[str, object]:
        with self._lock:
            return {
                "active_rule_version": self._active_rule.version,
                "rules_count": len(self._wal.list_rules()),
                "stale_gradient_flushes": self._grad.accumulator.stale_flushes,
                "mean_tearout_index": self._last_gate.mean_tearout_index,
                "rolling_drift_delta": self._last_gate.rolling_drift_delta,
                "drift_alert": self._last_gate.drift_alert,
                "quarantined_audits": [asdict(q) for q in self._last_gate.quarantined_audits],
                "wal": self._wal.audit_summary(limit=limit),
            }

    def run_parity_check(self, spec: SyntheticBatchSpec | None = None) -> ParityProbeReport:
        batch_spec = spec or SyntheticBatchSpec(
            48, 9922, self._active_rule.watermark_ts, True, True, 1e8, True
        )
        records = self._probe.generate_synthetic_batch(batch_spec)
        return self._probe.verify_five_state_parity(
            records, self._active_rule.version, batch_spec.watermark_ts
        )

    def run_benchmark(self, items: int = 400, batches: int = 8) -> BenchmarkResult:
        return self._probe.run_memory_benchmark(items, batches, self._active_rule.version)
