"""End-to-end orchestration pipeline connecting all eight karst ranking subpackages."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence

from caving_karst_rank.caver_pref_prep import CaverPrefPrepService, ExpeditionBrief
from caving_karst_rank.cavern_rank_journal import CavernRankJournalService
from caving_karst_rank.flood_surge_rerank import (
    FloodRerankCandidate,
    FloodSurgeRerankService,
)
from caving_karst_rank.karst_policy_vault import (
    InvalidationReport,
    KarstPolicyVaultService,
    PolicySnapshot,
    PublishPolicyRequest,
    RollbackPolicyRequest,
)
from caving_karst_rank.karst_ranking_eval import EvalCase, KarstRankingEvalService
from caving_karst_rank.karst_wal_db import KarstVersionConflictError, KarstWalStore
from caving_karst_rank.morph_div_mix import (
    MorphDivMixService,
    MorphQuotaPolicy,
    RankedMorphItem,
)
from caving_karst_rank.passage_match_ranker import (
    PassageCandidate,
    PassageMatchRankerService,
    RankerConfig,
)
from caving_karst_rank.siphon_welford_norm import (
    HYDRO_FEATURE_NAMES,
    HydroVector,
    SiphonWelfordNormService,
)


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def load_json_file(path: str | Path) -> Any:
    target = Path(path)
    if not target.is_absolute():
        target = _project_root() / target
    return json.loads(target.read_text(encoding="utf-8-sig"))


class KarstRankPipeline:
    """Coordinates preference prep, Welford norm, scoring, flood exclusion, diversity mixing, policy & journal."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        policy_path: str | Path | None = None,
        caves_path: str | Path | None = None,
    ) -> None:
        self.store = KarstWalStore(db_path=db_path)
        self.prep_service = CaverPrefPrepService()
        self.hydro_service = SiphonWelfordNormService()
        self.ranker_service = PassageMatchRankerService()
        self.mix_service = MorphDivMixService()
        self.flood_service = FloodSurgeRerankService()
        self.journal_service = CavernRankJournalService(self.store)
        self.eval_service = KarstRankingEvalService()
        self.policy_vault = KarstPolicyVaultService(
            store=self.store,
            subscribers={
                "passage_match_ranker": self.ranker_service,
                "flood_surge_rerank": self.flood_service,
                "cavern_rank_journal": self.journal_service,
            },
        )

        resolved_policy = policy_path or (_project_root() / "configs" / "karst_policy.json")
        resolved_caves = caves_path or (_project_root() / "configs" / "caves_seed.json")
        default_policy = load_json_file(resolved_policy)
        self.policy_vault.ensure_seeded(default_policy, note="initial-seed")
        self._default_caves: list[dict[str, Any]] = list(load_json_file(resolved_caves))

    def close(self) -> None:
        self.store.close()

    def active_policy(self) -> PolicySnapshot:
        return self.policy_vault.get_active()

    def build_candidates(self, raw_caves: list[dict[str, Any] | None] | None = None) -> list[PassageCandidate]:
        """Build candidates from raw dicts, dropping padding slots and canonicalizing order.

        None entries are treated as padded placeholder slots and skipped, and the
        surviving candidates are sorted by cave_id so that Welford snapshot fitting
        and downstream caches are invariant to input ordering (乱序/夹空位一致).
        """
        source = raw_caves if raw_caves is not None else self._default_caves
        candidates = [PassageCandidate.from_dict(item) for item in source if item is not None]
        candidates.sort(key=lambda c: c.cave_id)
        return candidates

    def apply_water_level_reports(
        self,
        reports: dict[str, Any] | Sequence[dict[str, Any]],
    ) -> dict[str, Any]:
        """Merge late-arriving water-level reports into the default cave corpus.

        Each report carries a cave_id plus either a nested "hydro" object or flat
        hydro channel keys (and optionally replacement "flood_windows"). Because
        the ranker and flood caches are content-addressed, the very next ranking
        retry observes the supplemented readings in safety scores and final ranks.
        """
        if isinstance(reports, dict):
            report_list: list[dict[str, Any]] = [reports]
        else:
            report_list = [r for r in reports if isinstance(r, dict)]

        by_id = {
            str(c.get("cave_id", "")): c
            for c in self._default_caves
            if isinstance(c, dict) and c.get("cave_id")
        }
        updated: list[str] = []
        missing: list[str] = []
        for rep in report_list:
            cave_id = str(rep.get("cave_id", "")).strip()
            target = by_id.get(cave_id)
            if not cave_id or target is None:
                missing.append(cave_id)
                continue
            hydro_patch = rep.get("hydro") if isinstance(rep.get("hydro"), dict) else {
                name: rep[name] for name in HYDRO_FEATURE_NAMES if name in rep
            }
            if hydro_patch:
                merged = dict(target.get("hydro") or {})
                merged.update(hydro_patch)
                target["hydro"] = merged
            if isinstance(rep.get("flood_windows"), list):
                target["flood_windows"] = list(rep["flood_windows"])
            updated.append(cave_id)
        return {
            "ok": True,
            "service": "caving_karst_rank",
            "updated": updated,
            "missing": missing,
        }

    def run_ranking(
        self,
        brief_payload: dict[str, Any],
        raw_caves: list[dict[str, Any] | None] | None = None,
        record_journal: bool = True,
        max_policy_retries: int = 3,
    ) -> dict[str, Any]:
        """Rank one team and emit the schedule only under a still-active policy.

        The schedule is computed against the active policy snapshot, then the
        emit (journal append / return) is gated on that version still being
        active. A concurrent publish/rollback invalidates the snapshot mid-run:
        the stale schedule is discarded and recomputed under the fresh policy,
        up to max_policy_retries, after which KarstVersionConflictError is raised.
        """
        candidates = self.build_candidates(raw_caves) if raw_caves is not None else None
        return self._run_ranking_gated(
            brief_payload,
            candidates=candidates,
            record_journal=record_journal,
            max_policy_retries=max_policy_retries,
        )

    def _run_ranking_gated(
        self,
        brief_payload: dict[str, Any],
        candidates: list[PassageCandidate] | None,
        record_journal: bool,
        max_policy_retries: int,
    ) -> dict[str, Any]:
        attempt = 0
        while True:
            policy_snap = self.active_policy()
            output, journal_payload, brief = self._compute_ranking(
                brief_payload, policy_snap, candidates=candidates
            )
            try:
                if record_journal:
                    entry = self.journal_service.record_run_if_active(
                        request_id=brief.brief_id,
                        config_hash=policy_snap.config_hash,
                        payload=journal_payload,
                        expected_version=policy_snap.version,
                    )
                else:
                    self.store.assert_active_version(policy_snap.version)
            except KarstVersionConflictError:
                attempt += 1
                if attempt > max_policy_retries:
                    raise
                continue
            if record_journal:
                output["journal_entry"] = {
                    "seq_id": entry.seq_id,
                    "entry_hash": entry.entry_hash,
                    "prev_hash": entry.prev_hash,
                }
            return output

    def _compute_ranking(
        self,
        brief_payload: dict[str, Any],
        policy_snap: PolicySnapshot,
        candidates: list[PassageCandidate] | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any], ExpeditionBrief]:
        """Compute one team's schedule under the given policy snapshot (no emit)."""
        brief: ExpeditionBrief = self.prep_service.parse(brief_payload)
        if candidates is None:
            candidates = self.build_candidates()
        policy_cfg = policy_snap.payload

        hydro_vectors: list[HydroVector] = [c.hydro for c in candidates]
        hydro_snapshot = self.hydro_service.fit_snapshot(hydro_vectors)

        ranker_cfg = RankerConfig(
            config_hash=policy_snap.config_hash,
            temperature=float(policy_cfg.get("temperature", 1.25)),
            ood_free_energy_threshold=float(policy_cfg.get("ood_free_energy_threshold", -0.35)),
            ood_hydro_norm_limit=float(policy_cfg.get("ood_hydro_norm_limit", 7.5)),
        )
        scored_batch = self.ranker_service.score_single(
            brief=brief,
            candidates=candidates,
            hydro_snapshot=hydro_snapshot,
            config=ranker_cfg,
        )

        by_id = {c.cave_id: c for c in candidates}
        score_by_id = {r.cave_id: r for r in scored_batch.results}

        flood_inputs = [
            FloodRerankCandidate(
                cave_id=r.cave_id,
                name=r.name,
                morphology=r.morphology,
                base_score=r.calibrated_score,
                flood_windows=by_id[r.cave_id].flood_windows,
            )
            for r in scored_batch.results
        ]
        flood_result = self.flood_service.rerank(
            candidates=flood_inputs,
            target_entry_time=brief.target_entry_utc,
            global_blackouts=policy_cfg.get("global_flood_blackouts") or (),
            pre_surge_buffer_minutes=int(policy_cfg.get("pre_surge_buffer_minutes", 45)),
            config_hash=policy_snap.config_hash,
        )

        mix_inputs = [
            RankedMorphItem(
                cave_id=entry.cave_id,
                name=entry.name,
                morphology=entry.morphology,
                score=entry.time_adjusted_score,
                eligibility_ok=score_by_id[entry.cave_id].eligibility_ok,
            )
            for entry in flood_result.surviving
        ]
        quota_policy = MorphQuotaPolicy.from_policy_dict(policy_cfg)
        mix_result = self.mix_service.mix(mix_inputs, quota_policy)

        flood_by_id = {entry.cave_id: entry for entry in flood_result.surviving}
        final_schedule = []
        for rank_pos, item in enumerate(mix_result.ordered_items, start=1):
            sc = score_by_id[item.cave_id]
            fl = flood_by_id[item.cave_id]
            final_schedule.append(
                {
                    "rank": rank_pos,
                    "cave_id": item.cave_id,
                    "name": item.name,
                    "morphology": item.morphology,
                    "calibrated_score": round(sc.calibrated_score, 6),
                    "match_probability": round(sc.match_probability, 6),
                    "free_energy": round(sc.free_energy, 6),
                    "time_adjusted_score": round(fl.time_adjusted_score, 6),
                    "pre_surge_penalty": round(fl.pre_surge_penalty, 6),
                    "minutes_to_next_surge": fl.minutes_to_next_surge,
                    "eligibility_ok": sc.eligibility_ok,
                }
            )

        output = {
            "ok": True,
            "service": "caving_karst_rank",
            "policy_version": policy_snap.version,
            "config_hash": policy_snap.config_hash,
            "wal_degraded": self.store.degraded,
            "brief": brief.to_dict(),
            "hydro_constant_channels": list(hydro_snapshot.constant_channels),
            "ranker_cache_hit": scored_batch.cache_hit,
            "flood_cache_hit": flood_result.cache_hit,
            "final_schedule": final_schedule,
            "morph_mix": {
                "target_slots": mix_result.target_slots,
                "allocated_quotas": mix_result.allocated_quotas,
                "actual_counts": mix_result.actual_counts,
                "window_relaxations": mix_result.window_relaxations,
                "conservation_verified": mix_result.conservation_verified,
            },
            "excluded_flood_windows": [ex.to_dict() for ex in flood_result.excluded],
            "overlap_conflicts": [cf.to_dict() for cf in flood_result.overlap_conflicts],
            "rejected_ood": [ood.to_dict() for ood in scored_batch.rejected_ood],
        }
        journal_payload = {
            "brief_id": brief.brief_id,
            "target_entry_utc": brief.target_entry_utc,
            "final_cave_ids": [row["cave_id"] for row in final_schedule],
            "excluded_cave_ids": [ex.cave_id for ex in flood_result.excluded],
            "ood_cave_ids": [ood.cave_id for ood in scored_batch.rejected_ood],
        }
        return output, journal_payload, brief

    def iter_batch_ranking(
        self,
        brief_payloads: Iterable[dict[str, Any]],
        raw_caves: list[dict[str, Any] | None] | None = None,
        record_journal: bool = True,
        max_policy_retries: int = 3,
    ) -> Iterator[dict[str, Any]]:
        """Stream per-team ranking results for a multi-team batch report (多队合报).

        Teams are processed strictly one at a time and yielded immediately, so
        peak memory stays proportional to a single team's working set plus the
        collected outputs. Each team is emitted only under a still-active policy;
        teams caught mid-rollback are recomputed under the fresh policy, and a
        team that still cannot be emitted is flagged emitted=False without
        blocking the remaining teams.
        """
        shared_candidates = self.build_candidates(raw_caves) if raw_caves is not None else None
        for index, payload in enumerate(brief_payloads):
            candidates = shared_candidates
            if isinstance(payload, dict) and payload.get("candidates") is not None:
                candidates = self.build_candidates(payload.get("candidates"))
            try:
                output = self._run_ranking_gated(
                    payload,
                    candidates=candidates,
                    record_journal=record_journal,
                    max_policy_retries=max_policy_retries,
                )
                output["batch_index"] = index
                output["emitted"] = True
                yield output
            except Exception as exc:
                brief_id = str(payload.get("brief_id", "")) if isinstance(payload, dict) else ""
                error: dict[str, Any] = {
                    "code": str(getattr(exc, "code", type(exc).__name__)),
                    "message": str(exc),
                }
                if isinstance(exc, KarstVersionConflictError):
                    error["expected_version"] = exc.expected_version
                    error["actual_version"] = exc.actual_version
                yield {
                    "ok": False,
                    "service": "caving_karst_rank",
                    "batch_index": index,
                    "brief_id": brief_id,
                    "emitted": False,
                    "error": error,
                }

    def run_batch_ranking(
        self,
        brief_payloads: Iterable[dict[str, Any]],
        raw_caves: list[dict[str, Any] | None] | None = None,
        record_journal: bool = True,
        max_policy_retries: int = 3,
    ) -> dict[str, Any]:
        """Collect a multi-team batch report; each team's scores/ranks match solo runs."""
        teams = list(
            self.iter_batch_ranking(
                brief_payloads,
                raw_caves=raw_caves,
                record_journal=record_journal,
                max_policy_retries=max_policy_retries,
            )
        )
        emitted_count = sum(1 for team in teams if team.get("emitted"))
        return {
            "ok": True,
            "service": "caving_karst_rank",
            "team_count": len(teams),
            "emitted_count": emitted_count,
            "suppressed_count": len(teams) - emitted_count,
            "teams": teams,
        }

    def run_demo(self) -> dict[str, Any]:
        briefs = load_json_file("sample_data/dirty_leader_briefs.json")
        clean_brief = briefs[0]
        return self.run_ranking(clean_brief)

    def run_degraded(self) -> dict[str, Any]:
        briefs = load_json_file("sample_data/dirty_leader_briefs.json")
        dirty_caves = load_json_file("sample_data/dirty_karst_routes.json")
        combined_caves = list(self._default_caves) + list(dirty_caves)
        degraded_brief = briefs[2]
        return self.run_ranking(degraded_brief, raw_caves=combined_caves)

    def publish_policy(self, expected_version: int, payload: dict[str, Any], note: str = "publish") -> dict[str, Any]:
        snap, inv = self.policy_vault.publish(
            PublishPolicyRequest(expected_version=expected_version, payload=payload, note=note)
        )
        return self._format_policy_mutation(snap, inv)

    def rollback_policy(self, expected_version: int, target_version: int, note: str = "rollback") -> dict[str, Any]:
        snap, inv = self.policy_vault.rollback(
            RollbackPolicyRequest(expected_version=expected_version, target_version=target_version, note=note)
        )
        return self._format_policy_mutation(snap, inv)

    def _format_policy_mutation(self, snap: PolicySnapshot, inv: InvalidationReport) -> dict[str, Any]:
        return {
            "ok": True,
            "service": "caving_karst_rank",
            "policy": snap.to_dict(),
            "cache_invalidation": inv.to_dict(),
        }

    def evaluate_bench(self, bench_path: str | Path, k: int = 5) -> dict[str, Any]:
        raw_cases = load_json_file(bench_path)
        cases = [EvalCase.from_dict(item) for item in raw_cases]
        report = self.eval_service.evaluate(cases, k=k)
        return {
            "ok": True,
            "service": "caving_karst_rank",
            "report": report.to_dict(),
        }

    def export_journal(self, destination: str | Path) -> dict[str, Any]:
        snap = self.active_policy()
        exported = self.journal_service.atomic_export_json(
            destination=destination,
            config_hash=snap.config_hash,
        )
        return {
            "ok": True,
            "service": "caving_karst_rank",
            "export": exported.to_dict(),
        }
