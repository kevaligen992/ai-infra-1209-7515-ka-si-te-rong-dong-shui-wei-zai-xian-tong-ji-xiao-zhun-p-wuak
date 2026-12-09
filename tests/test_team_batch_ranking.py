"""Tests for late water-level retries, multi-team batch consistency, rollback emit gating, and memory bounds."""

from __future__ import annotations

import copy
import gc
import json
import random
import tempfile
import threading
import tracemalloc
import unittest
import urllib.request
from pathlib import Path

from caving_karst_rank.caver_pref_prep import parse_expedition_brief
from caving_karst_rank.karst_wal_db import KarstVersionConflictError
from caving_karst_rank.passage_match_ranker import (
    PassageCandidate,
    PassageMatchRankerService,
    RankerConfig,
)
from caving_karst_rank.pipeline import KarstRankPipeline, load_json_file
from caving_karst_rank.server import create_server
from caving_karst_rank.siphon_welford_norm import HydroVector, SiphonWelfordNormService

BRIEF_TEXT = "L3 6人 IPX7 竖井 水洞 垂深120m 2026-06-15T10:00:00+08:00"


def _brief_payload(idx: int) -> dict:
    return {
        "brief_id": f"TEAM-{idx:04d}",
        "raw_text": (
            f"L{1 + idx % 4} {4 + idx % 6}人 IPX{2 + idx % 6} "
            f"竖井 水洞 垂深{60 + idx % 90}m 2026-06-15T10:00:00+08:00"
        ),
    }


def _schedule_scores(output: dict, cave_id: str) -> tuple[int, float] | None:
    for row in output["final_schedule"]:
        if row["cave_id"] == cave_id:
            return row["rank"], row["calibrated_score"]
    return None


class TestLateWaterLevelRetry(unittest.TestCase):
    """补报水位后重试必须反映到安全分与最终排位，不得沿用旧缓存。"""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "batch.sqlite3"

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_late_water_level_report_updates_safety_score_and_final_rank(self) -> None:
        pipeline = KarstRankPipeline(db_path=self.db_path)
        try:
            brief = {"brief_id": "TEAM-HYDRO", "raw_text": BRIEF_TEXT}
            first = pipeline.run_ranking(brief)
            self.assertFalse(first["ranker_cache_hit"])
            before = _schedule_scores(first, "CAVE-GZ-01")
            self.assertIsNotNone(before)

            second = pipeline.run_ranking(brief)
            self.assertTrue(second["ranker_cache_hit"])
            self.assertEqual(first["final_schedule"], second["final_schedule"])

            report = pipeline.apply_water_level_reports(
                [{"cave_id": "CAVE-GZ-01", "hydro": {"flow_m3_s": 40.0, "turbidity_ntu": 800.0}}]
            )
            self.assertEqual(report["updated"], ["CAVE-GZ-01"])
            self.assertEqual(report["missing"], [])

            third = pipeline.run_ranking(brief)
            self.assertFalse(third["ranker_cache_hit"], "补报水位后重试必须重新评分而非命中旧缓存")
            after = _schedule_scores(third, "CAVE-GZ-01")
            self.assertIsNotNone(after)
            self.assertLess(after[1], before[1], "晚到的高水位必须拉低该洞安全分")
            self.assertGreater(after[0], before[0], "安全分下降必须反映到最终排位后移")
            self.assertNotEqual(
                [r["cave_id"] for r in first["final_schedule"]],
                [r["cave_id"] for r in third["final_schedule"]],
            )
        finally:
            pipeline.close()

    def test_retry_with_updated_candidate_payload_bypasses_stale_cache(self) -> None:
        pipeline = KarstRankPipeline(db_path=self.db_path)
        try:
            caves_v1 = load_json_file("configs/caves_seed.json")
            brief = {"brief_id": "TEAM-RETRY", "raw_text": BRIEF_TEXT}
            first = pipeline.run_ranking(brief, raw_caves=caves_v1)
            again = pipeline.run_ranking(brief, raw_caves=caves_v1)
            self.assertTrue(again["ranker_cache_hit"])

            caves_v2 = copy.deepcopy(caves_v1)
            for cave in caves_v2:
                if cave["cave_id"] == "CAVE-GZ-01":
                    cave["hydro"]["flow_m3_s"] = 35.0
                    cave["hydro"]["turbidity_ntu"] = 650.0
            third = pipeline.run_ranking(brief, raw_caves=caves_v2)
            self.assertFalse(third["ranker_cache_hit"])
            self.assertNotEqual(first["final_schedule"], third["final_schedule"])

            # 旧数据重放仍命中各自缓存，互不污染
            replay = pipeline.run_ranking(brief, raw_caves=caves_v1)
            self.assertTrue(replay["ranker_cache_hit"])
            self.assertEqual(first["final_schedule"], replay["final_schedule"])
        finally:
            pipeline.close()

    def test_late_flood_window_report_excludes_cave_on_retry(self) -> None:
        pipeline = KarstRankPipeline(db_path=self.db_path)
        try:
            brief = {"brief_id": "TEAM-FLOOD", "raw_text": BRIEF_TEXT}
            first = pipeline.run_ranking(brief)
            self.assertIn("CAVE-GZ-03", [r["cave_id"] for r in first["final_schedule"]])

            pipeline.apply_water_level_reports(
                [
                    {
                        "cave_id": "CAVE-GZ-03",
                        "flood_windows": [
                            {
                                "window_id": "FW-LATE-01",
                                "start_utc": "2026-06-15T01:00:00Z",
                                "end_utc": "2026-06-15T05:00:00Z",
                                "severity": "high",
                            }
                        ],
                    }
                ]
            )
            second = pipeline.run_ranking(brief)
            self.assertFalse(second["flood_cache_hit"], "补报涨水窗后必须重新判定")
            excluded_ids = {e["cave_id"] for e in second["excluded_flood_windows"]}
            self.assertIn("CAVE-GZ-03", excluded_ids)
            self.assertNotIn("CAVE-GZ-03", [r["cave_id"] for r in second["final_schedule"]])
        finally:
            pipeline.close()


class TestBatchVsSingleConsistency(unittest.TestCase):
    """多队合报（含乱序/夹空位候选）必须与逐队办理结果一致。"""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "batch.sqlite3"

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_batch_results_match_team_by_team_processing(self) -> None:
        briefs = [_brief_payload(i) for i in range(24)]
        solo_pipeline = KarstRankPipeline(db_path=self.db_path)
        try:
            singles = [solo_pipeline.run_ranking(b) for b in briefs]
        finally:
            solo_pipeline.close()

        batch_pipeline = KarstRankPipeline(db_path=Path(self.tmpdir.name) / "batch2.sqlite3")
        try:
            batch = batch_pipeline.run_batch_ranking(briefs)
        finally:
            batch_pipeline.close()

        self.assertEqual(batch["team_count"], len(briefs))
        self.assertEqual(batch["emitted_count"], len(briefs))
        for solo, team in zip(singles, batch["teams"]):
            self.assertTrue(team["emitted"])
            self.assertEqual(solo["final_schedule"], team["final_schedule"])
            self.assertEqual(solo["rejected_ood"], team["rejected_ood"])
            self.assertEqual(solo["excluded_flood_windows"], team["excluded_flood_windows"])
            self.assertEqual(solo["morph_mix"], team["morph_mix"])

    def test_batch_with_shuffled_and_gapped_candidates_matches_canonical(self) -> None:
        caves = load_json_file("configs/caves_seed.json")
        team_payloads = []
        for i in range(6):
            rng = random.Random(5000 + i)
            shuffled = list(caves)
            rng.shuffle(shuffled)
            gapped: list[dict | None] = list(shuffled)
            gapped.insert(rng.randrange(len(gapped)), None)  # 夹空位
            gapped.append(None)
            payload = _brief_payload(100 + i)
            payload["candidates"] = gapped
            team_payloads.append(payload)

        batch_pipeline = KarstRankPipeline(db_path=self.db_path)
        try:
            batch = batch_pipeline.run_batch_ranking(team_payloads)
        finally:
            batch_pipeline.close()

        solo_pipeline = KarstRankPipeline(db_path=Path(self.tmpdir.name) / "solo.sqlite3")
        try:
            for payload, team in zip(team_payloads, batch["teams"]):
                canonical = {k: v for k, v in payload.items() if k != "candidates"}
                solo = solo_pipeline.run_ranking(canonical)
                self.assertTrue(team["emitted"])
                self.assertEqual(
                    solo["final_schedule"],
                    team["final_schedule"],
                    f"乱序/夹空位候选的 {payload['brief_id']} 结果必须与逐队办理一致",
                )
                self.assertEqual(solo["rejected_ood"], team["rejected_ood"])
        finally:
            solo_pipeline.close()

    def test_ranker_score_batch_shuffled_and_gapped_rows_invariance(self) -> None:
        hydro = SiphonWelfordNormService()
        caves = [
            PassageCandidate(
                cave_id=f"CAVE-{tag}",
                name=f"洞{tag}",
                morphology=morph,
                required_srt=2,
                required_waterproof=4,
                max_team_size=8,
                vertical_depth_m=60.0,
                base_match_logit=logit,
                hydro=HydroVector(f"CAVE-{tag}", flow, 100000.0 + off, turb, 2.0, 14.0),
            )
            for tag, morph, logit, flow, off, turb in [
                ("A", "shaft", 2.4, 0.25, 30.0, 4.0),
                ("B", "stream", 2.1, 1.8, 120.0, 11.0),
                ("C", "dry_gallery", 1.9, 0.05, 10.0, 1.2),
                ("OOD1", "stream", 9.5, 85.0, 4500.0, 900.0),
                ("OOD2", "stream", 8.5, 70.0, 3800.0, 700.0),
            ]
        ]
        snap = hydro.fit_snapshot([c.hydro for c in caves])
        cfg = RankerConfig(config_hash="hash-inv", temperature=1.5, ood_hydro_norm_limit=1.5)
        brief = parse_expedition_brief(
            {"brief_id": "BR-INV", "raw_text": "L3 IPX8 5人 水洞 垂深100m 2026-06-15T02:00:00Z"}
        )

        ranker = PassageMatchRankerService()
        single = ranker.score_single(brief, caves, snap, cfg)
        self.assertEqual([r.cave_id for r in single.rejected_ood], ["CAVE-OOD1", "CAVE-OOD2"])

        shuffled = [caves[3], caves[0], caves[4], caves[2], caves[1], None, None]
        mask = [1, 1, 1, 1, 1, 0, 0]
        batch = ranker.score_batch([brief], [shuffled], [mask], snap, cfg)
        row = batch[0]
        self.assertEqual([r.cave_id for r in row.results], [r.cave_id for r in single.results])
        self.assertEqual(
            [r.cave_id for r in row.rejected_ood],
            [r.cave_id for r in single.rejected_ood],
            "乱序候选的 OOD 名单顺序必须与逐队办理一致",
        )
        for r_batch, r_single in zip(row.results, single.results):
            self.assertEqual(r_batch.calibrated_score, r_single.calibrated_score)
            self.assertEqual(r_batch.free_energy, r_single.free_energy)


class TestRollbackEmitGating(unittest.TestCase):
    """并发回滚时，已失效策略不得发出排程；其余队伍仍按时拿到排程。"""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "gate.sqlite3"

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def _publish_v2(self, pipeline: KarstRankPipeline) -> None:
        snap = pipeline.active_policy()
        payload = dict(snap.payload)
        payload["pre_surge_buffer_minutes"] = 30
        pipeline.publish_policy(expected_version=snap.version, payload=payload, note="tighten")

    def test_concurrent_rollback_does_not_emit_stale_schedule(self) -> None:
        pipeline = KarstRankPipeline(db_path=self.db_path)
        try:
            self._publish_v2(pipeline)
            self.assertEqual(pipeline.active_policy().version, 2)

            original = pipeline.active_policy
            state = {"rolled": False}

            def wrapped():
                snap = original()
                if not state["rolled"]:
                    state["rolled"] = True
                    pipeline.rollback_policy(expected_version=snap.version, target_version=1)
                return snap

            pipeline.active_policy = wrapped
            try:
                res = pipeline.run_ranking({"brief_id": "TEAM-GATE", "raw_text": BRIEF_TEXT})
            finally:
                pipeline.active_policy = original

            active = pipeline.active_policy()
            self.assertEqual(active.version, 3)
            self.assertEqual(res["policy_version"], 3, "回滚后发出的排程必须采用回滚后的策略版本")
            self.assertEqual(res["config_hash"], active.config_hash)
            entries = pipeline.journal_service.list_entries()
            self.assertEqual(len(entries), 1, "失效策略的排程不得落账")
            self.assertEqual(entries[0].config_hash, active.config_hash)
            self.assertTrue(pipeline.journal_service.verify_integrity().valid)
        finally:
            pipeline.close()

    def test_batch_rollback_emits_only_active_policy_after_rollback(self) -> None:
        pipeline = KarstRankPipeline(db_path=self.db_path)
        try:
            self._publish_v2(pipeline)
            old_hash = pipeline.active_policy().config_hash
            briefs = [_brief_payload(i) for i in range(12)]

            original = pipeline.active_policy
            calls = {"n": 0}

            def wrapped():
                calls["n"] += 1
                snap = original()
                if calls["n"] == 4:  # 第 4 队计算期间注入回滚
                    pipeline.rollback_policy(expected_version=snap.version, target_version=1)
                return snap

            pipeline.active_policy = wrapped
            try:
                batch = pipeline.run_batch_ranking(briefs)
            finally:
                pipeline.active_policy = original

            new_hash = pipeline.active_policy().config_hash
            self.assertNotEqual(old_hash, new_hash)
            self.assertEqual(batch["emitted_count"], len(briefs), "所有队伍都应按时拿到排程")
            hashes = [t["config_hash"] for t in batch["teams"]]
            for h in hashes[:3]:
                self.assertEqual(h, old_hash, "回滚前已发出的排程保持原策略")
            for h in hashes[3:]:
                self.assertEqual(h, new_hash, "回滚后发出的排程不得沿用失效策略的分数")
            transitions = sum(1 for a, b in zip(hashes, hashes[1:]) if a != b)
            self.assertEqual(transitions, 1)

            entries = pipeline.journal_service.list_entries()
            self.assertEqual(len(entries), len(briefs))
            self.assertEqual([e.config_hash for e in entries], hashes)
            self.assertTrue(pipeline.journal_service.verify_integrity().valid)
        finally:
            pipeline.close()

    def test_flapping_policy_suppresses_only_affected_team(self) -> None:
        pipeline = KarstRankPipeline(db_path=self.db_path)
        try:
            self._publish_v2(pipeline)
            briefs = [_brief_payload(i) for i in range(8)]

            original = pipeline.active_policy
            flap = {"on": False}

            def wrapped():
                snap = original()
                if flap["on"]:
                    pipeline.rollback_policy(expected_version=snap.version, target_version=1)
                return snap

            pipeline.active_policy = wrapped
            results = []
            try:
                it = pipeline.iter_batch_ranking(briefs, max_policy_retries=2)
                for idx in range(len(briefs)):
                    flap["on"] = idx == 5  # 仅第 6 队办理期间策略持续抖动
                    results.append(next(it))
            finally:
                flap["on"] = False
                pipeline.active_policy = original

            suppressed = [r for r in results if not r["emitted"]]
            self.assertEqual(len(suppressed), 1)
            self.assertEqual(suppressed[0]["batch_index"], 5)
            self.assertEqual(suppressed[0]["error"]["code"], "STALE_POLICY_VERSION")
            emitted = [r for r in results if r["emitted"]]
            self.assertEqual(len(emitted), len(briefs) - 1, "其余队伍必须按时拿到排程")
            entries = pipeline.journal_service.list_entries()
            self.assertEqual(len(entries), len(briefs) - 1)
            self.assertTrue(pipeline.journal_service.verify_integrity().valid)
        finally:
            pipeline.close()

    def test_threaded_rankings_never_emit_invalidated_policy(self) -> None:
        pipeline = KarstRankPipeline(db_path=self.db_path)
        try:
            self._publish_v2(pipeline)
            known_hashes = {pipeline.active_policy().config_hash}
            outcomes: list[dict] = []
            errors: list[BaseException] = []
            lock = threading.Lock()

            def worker(tag: int) -> None:
                for i in range(10):
                    brief = {"brief_id": f"THR-{tag}-{i}", "raw_text": BRIEF_TEXT}
                    try:
                        res = pipeline.run_ranking(brief)
                        with lock:
                            outcomes.append(res)
                    except KarstVersionConflictError:
                        with lock:
                            outcomes.append({"config_hash": None, "suppressed": True})
                    except BaseException as exc:  # noqa: BLE001
                        with lock:
                            errors.append(exc)

            threads = [threading.Thread(target=worker, args=(t,)) for t in range(4)]
            for t in threads:
                t.start()
            for round_no in range(3):
                threading.Event().wait(0.05)
                snap = pipeline.active_policy()
                pipeline.rollback_policy(expected_version=snap.version, target_version=1)
                with lock:
                    known_hashes.add(pipeline.active_policy().config_hash)
            for t in threads:
                t.join(timeout=30)

            self.assertEqual(errors, [])
            self.assertEqual(len(outcomes), 40)
            suppressed = [o for o in outcomes if o.get("suppressed")]
            self.assertEqual(suppressed, [], "有限次回滚下重试必须兜底，不得有队伍被抑制")
            for res in outcomes:
                self.assertIn(res["config_hash"], known_hashes)
            self.assertTrue(pipeline.journal_service.verify_integrity(limit=100).valid)
        finally:
            pipeline.close()


class TestBatchMemoryBound(unittest.TestCase):
    """千队合报峰值内存不得超过逐队收齐结果的两倍。"""

    def test_thousand_team_batch_peak_memory_within_twice_single(self) -> None:
        briefs = [_brief_payload(i) for i in range(1000)]

        solo_pipeline = KarstRankPipeline(db_path=":memory:")
        try:
            gc.collect()
            tracemalloc.start()
            singles = [solo_pipeline.run_ranking(b) for b in briefs]
            _, peak_single = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            self.assertEqual(len(singles), 1000)
            del singles
        finally:
            solo_pipeline.close()

        batch_pipeline = KarstRankPipeline(db_path=":memory:")
        try:
            gc.collect()
            tracemalloc.start()
            batch = batch_pipeline.run_batch_ranking(briefs)
            _, peak_batch = tracemalloc.get_traced_memory()
            tracemalloc.stop()
        finally:
            batch_pipeline.close()

        self.assertEqual(batch["team_count"], 1000)
        self.assertEqual(batch["emitted_count"], 1000)
        self.assertLessEqual(
            peak_batch,
            2 * peak_single,
            f"千队合报峰值内存 {peak_batch} 超过逐队收齐 {peak_single} 的两倍",
        )


class TestBatchHttpAndCli(unittest.TestCase):
    """HTTP 合报端点与补报水位端点的结构化行为。"""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "http.sqlite3"

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_http_batch_and_hydro_report_routes(self) -> None:
        httpd, pipeline = create_server(host="127.0.0.1", port=0, db_path=self.db_path)
        port = httpd.server_address[1]
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"

        def _post(path: str, payload: dict) -> tuple[int, dict]:
            req = urllib.request.Request(
                f"{base}{path}",
                data=json.dumps(payload).encode("utf-8"),
                method="POST",
            )
            req.add_header("Content-Type", "application/json")
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))

        try:
            briefs = [_brief_payload(i) for i in range(5)]
            st, batch = _post("/api/v1/rerank/batch", {"briefs": briefs})
            self.assertEqual(st, 200)
            self.assertEqual(batch["team_count"], 5)
            self.assertEqual(batch["emitted_count"], 5)

            st, rep = _post(
                "/api/v1/hydro/report",
                {"reports": [{"cave_id": "CAVE-GZ-01", "hydro": {"flow_m3_s": 30.0}}]},
            )
            self.assertEqual(st, 200)
            self.assertEqual(rep["updated"], ["CAVE-GZ-01"])

            st, again = _post("/api/v1/rerank/batch", {"briefs": briefs[:1]})
            self.assertEqual(st, 200)
            self.assertFalse(again["teams"][0]["ranker_cache_hit"])
        finally:
            httpd.shutdown()
            httpd.server_close()
            pipeline.close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
