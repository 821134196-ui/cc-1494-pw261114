"""restore_service 的单元测试。运行: python3 -m unittest discover -s tests -v"""
from __future__ import annotations

import unittest

from restore_service import (
    Cancellation,
    DeadlineScheduler,
    DiskGeometry,
    FileEntry,
    ManifestEntry,
    ManifestService,
    RestoreRequest,
    RestoreService,
    SequentialScheduler,
)
from restore_service.sample_workload import (
    build_cancellations,
    build_catalog,
    build_requests,
)

GEOM = DiskGeometry(num_blocks=128)


def run_sample(policy: str) -> dict:
    scheduler = SequentialScheduler() if policy == "sequential" else DeadlineScheduler()
    service = RestoreService(build_catalog(), GEOM, scheduler)
    return service.restore(build_requests(), build_cancellations())


def req(report: dict, rid: str) -> dict:
    return next(r for r in report["requests"] if r["request_id"] == rid)


def batches(report: dict) -> list[dict]:
    return [e for e in report["events"] if e["kind"] == "read-batch"]


class ManifestTests(unittest.TestCase):
    """依赖清单阶段"""

    def test_missing_files_recorded(self):
        resolved = ManifestService(build_catalog()).resolve_all(build_requests())
        self.assertEqual(resolved["R3"].missing_files, ["idx-legacy"])
        self.assertEqual(resolved["R6"].missing_files, ["ghost-file-1", "ghost-file-2"])
        self.assertEqual(resolved["R1"].missing_files, [])

    def test_blocks_resolved_from_catalog(self):
        resolved = ManifestService(build_catalog()).resolve_all(build_requests())
        r2 = resolved["R2"]
        self.assertEqual(r2.critical_blocks, set(range(24, 26)) | set(range(50, 62)))
        self.assertIn(8, r2.all_blocks)  # base-os 的块

    def test_cold_files_flagged(self):
        resolved = ManifestService(build_catalog()).resolve_all(build_requests())
        self.assertEqual(resolved["R1"].cold_blocks, set(range(108, 114)))
        self.assertEqual(resolved["R6"].cold_blocks, set(range(118, 124)))
        self.assertEqual(resolved["R2"].cold_blocks, set())


class SharedReadTests(unittest.TestCase):
    """多个请求共享同一段顺序读"""

    def test_shared_blocks_read_once_delivered_to_all(self):
        # 两个请求都要同一个文件:物理上只读一遍,两个请求都完成
        catalog = {"f": FileEntry("f", (10, 11, 12))}
        E = ManifestEntry
        requests = [
            RestoreRequest("A", 0, 100, (E("f"),)),
            RestoreRequest("B", 0, 100, (E("f"),)),
        ]
        service = RestoreService(catalog, GEOM, SequentialScheduler())
        report = service.restore(requests)
        self.assertEqual(report["metrics"]["blocks_read"], 3)
        self.assertEqual(report["metrics"]["blocks_delivered"], 6)
        self.assertEqual(report["metrics"]["shared_read_savings"], 3)
        self.assertTrue(all(r["deadline_met"] for r in report["requests"]))


class CancellationTests(unittest.TestCase):
    """取消时正在为其他请求读的共同块被保留"""

    def test_cancel_truncates_batch_and_retains_shared_blocks(self):
        report = run_sample("sequential")
        cancel = next(a for a in report["affected_requests"] if a["type"] == "cancelled")
        self.assertEqual(cancel["request"], "R4")
        # t=15 时正在读的 base-os 共同块保留给了 R1/R2/R3
        self.assertEqual(cancel["retained_shared_blocks_inflight"], list(range(8, 16)))
        self.assertEqual(cancel["beneficiaries"], ["R1", "R2", "R3"])
        # 还没读的 lib-common 共同块留在队列里
        self.assertEqual(cancel["kept_pending_for_others"], list(range(16, 22)))
        # R4 独占的 media-a 块被丢弃,且之后从未被读
        self.assertEqual(cancel["dropped_sole_blocks"], list(range(70, 80)))
        for b in batches(report):
            self.assertFalse(b["start"] <= 70 <= b["end"] or b["start"] <= 79 <= b["end"],
                             f"media-a 块不应再被读: {b}")
        # 共同块的其他请求不受影响,照常完成
        self.assertEqual(req(report, "R1")["state"], "completed")
        self.assertEqual(req(report, "R3")["state"], "completed")

    def test_first_batch_truncated_at_cancel_time(self):
        report = run_sample("sequential")
        first = batches(report)[0]
        self.assertTrue(first["truncated"])
        self.assertEqual(first["blocks"], 8)  # 取消前只读完 8 块,剩余重新排队


class DeadlinePolicyTests(unittest.TestCase):
    """按完成期限插队 vs 磁盘顺序优先"""

    def test_sequential_misses_critical_deadlines(self):
        report = run_sample("sequential")
        r2, r5 = req(report, "R2"), req(report, "R5")
        self.assertFalse(r2["deadline_met"])           # db-shard 读完时已过截止
        self.assertFalse(r2["critical_all_in_time"])
        self.assertEqual(r5["state"], "expired")       # 关键文件都没来得及读
        expired = next(a for a in report["affected_requests"]
                       if a["type"] == "expired" and a["request"] == "R5")
        self.assertEqual(expired["critical_files_missed"], ["snap-meta"])

    def test_deadline_policy_saves_critical_files(self):
        report = run_sample("deadline")
        r2, r5 = req(report, "R2"), req(report, "R5")
        self.assertTrue(r2["deadline_met"])            # 关键块插队,R2 按期完成
        self.assertTrue(r2["critical_all_in_time"])
        # R5 的关键文件在截止前抢到,非关键文件来不及 -> 过期但关键文件保住
        snap_meta = next(f for f in r5["files"] if f["file_id"] == "snap-meta")
        self.assertTrue(snap_meta["in_time"])
        self.assertEqual(r5["state"], "expired")
        expired = next(a for a in report["affected_requests"]
                       if a["type"] == "expired" and a["request"] == "R5")
        self.assertEqual(expired["critical_files_missed"], [])
        self.assertEqual(expired["undelivered_files"], ["snap-data"])

    def test_preemption_costs_extra_seeks(self):
        seq, ddl = run_sample("sequential"), run_sample("deadline")
        self.assertGreater(ddl["metrics"]["seek_time"], seq["metrics"]["seek_time"])
        self.assertGreater(ddl["metrics"]["deadlines_met"], seq["metrics"]["deadlines_met"])
        preempts = [b for b in batches(ddl) if b["reason"].startswith("deadline-preempt")]
        self.assertEqual(len(preempts), 3)  # R5 一次 + R2 两次


class CofetchTests(unittest.TestCase):
    """一起取冷文件"""

    def test_cold_files_cofetched_without_dedicated_seek(self):
        for policy in ("sequential", "deadline"):
            report = run_sample(policy)
            self.assertEqual(report["metrics"]["cold_files_cofetched"], 2)
            cofetch_batches = [b for b in batches(report) if b["cofetch"]]
            # 冷文件块挂在别的顺序读批次尾巴上,没有为它们专门寻道
            self.assertTrue(cofetch_batches)
            for b in cofetch_batches:
                self.assertGreater(b["end"], 99)  # 冷区块顺路带出

    def test_cofetch_gap_blocks_counted_as_wasted(self):
        report = run_sample("sequential")
        # 冷区前的间隙块(100-107、114-117)被物理读出但无人接收
        self.assertEqual(report["metrics"]["blocks_wasted"], 12)


class ReportTests(unittest.TestCase):
    """结果发布"""

    def test_missing_files_in_report(self):
        for policy in ("sequential", "deadline"):
            report = run_sample(policy)
            self.assertEqual(req(report, "R3")["missing_files"], ["idx-legacy"])
            self.assertEqual(req(report, "R6")["missing_files"],
                             ["ghost-file-1", "ghost-file-2"])

    def test_affected_requests_cover_cancel_expire_and_late(self):
        report = run_sample("sequential")
        types = {(a["type"], a["request"]) for a in report["affected_requests"]}
        self.assertIn(("cancelled", "R4"), types)
        self.assertIn(("expired", "R5"), types)
        self.assertIn(("deadline-missed", "R2"), types)

    def test_request_with_only_missing_files_completes_immediately(self):
        service = RestoreService({}, GEOM, SequentialScheduler())
        report = service.restore([RestoreRequest("X", 0, 10, (ManifestEntry("nope"),))])
        r = req(report, "X")
        self.assertEqual(r["state"], "completed")
        self.assertEqual(r["missing_files"], ["nope"])
        self.assertEqual(report["metrics"]["blocks_read"], 0)


if __name__ == "__main__":
    unittest.main()
