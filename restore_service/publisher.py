"""结果发布阶段:收集恢复过程事件,生成每个请求的恢复结果与整体报告。

报告内容:
- 每个请求的状态、每个文件的恢复时间、实际缺失文件
- 受影响的恢复请求(被取消 / 过期 / 逾期完成)及其细节
- 磁盘指标(寻道次数、读块数、共享读节省、冷文件一起取等)
"""
from __future__ import annotations

from .model import RequestState
from .scheduler import ReadBatch, RequestRuntime


class ResultPublisher:
    def __init__(self) -> None:
        self.events: list[dict] = []
        self.seeks = 0
        self.seek_time = 0.0
        self.blocks_read = 0            # 物理读出的块数
        self.blocks_delivered = 0       # 块 x 请求的投递次数(共享块一块投多请求)
        self.blocks_wasted = 0          # 读出但没有请求接收的块(一起取的间隙块等)
        self.cofetch_delivered = 0      # 通过"一起取冷文件"投递的块数
        self.delivered_blocks: set[int] = set()
        self.affected: list[dict] = []  # 受影响的恢复请求

    # ---- 事件记录 ----

    def log(self, t: float, kind: str, **data) -> None:
        self.events.append({"t": round(t, 3), "kind": kind, **data})

    def on_batch(self, t0: float, batch: ReadBatch, seek: float,
                 read_blocks: int, truncated: bool, t_end: float) -> None:
        if seek > 0:
            self.seeks += 1
        self.seek_time += seek
        self.blocks_read += read_blocks
        self.log(t0, "read-batch", start=batch.start, end=batch.end,
                 reason=batch.reason, seek=round(seek, 2), blocks=read_blocks,
                 cofetch=sorted(batch.cofetch_blocks), truncated=truncated,
                 t_end=round(t_end, 3))

    def on_block_delivered(self, t: float, block: int, rid: str, cofetch: bool) -> None:
        self.blocks_delivered += 1
        self.delivered_blocks.add(block)
        if cofetch:
            self.cofetch_delivered += 1

    def on_block_wasted(self, t: float, block: int) -> None:
        self.blocks_wasted += 1

    def on_file_restored(self, t: float, rid: str, file_id: str, cofetch: bool) -> None:
        self.log(t, "file-restored", request=rid, file=file_id, via_cofetch=cofetch)

    def on_request_completed(self, t: float, rt: RequestRuntime) -> None:
        req = rt.request
        self.log(t, "request-completed", request=req.request_id)
        if t > req.deadline:
            late_critical = [f.file_id for f in rt.resolved.files
                             if f.critical and rt.file_restored_at.get(f.file_id, 0) > req.deadline]
            self.affected.append({
                "type": "deadline-missed",
                "request": req.request_id,
                "completed_at": round(t, 3),
                "deadline": req.deadline,
                "late_by": round(t - req.deadline, 3),
                "critical_files_late": late_critical,
            })

    def on_request_expired(self, t: float, rt: RequestRuntime,
                           undelivered: list[str], critical_missed: list[str]) -> None:
        self.log(t, "request-expired", request=rt.request.request_id,
                 undelivered=undelivered, critical_missed=critical_missed)
        self.affected.append({
            "type": "expired",
            "request": rt.request.request_id,
            "at": round(t, 3),
            "deadline": rt.request.deadline,
            "undelivered_files": undelivered,
            "critical_files_missed": critical_missed,
        })

    def on_request_cancelled(self, t: float, rt: RequestRuntime,
                             retained_inflight: list[int], kept_pending: list[int],
                             dropped_sole: list[int], beneficiaries: list[str]) -> None:
        self.log(t, "request-cancelled", request=rt.request.request_id,
                 retained_inflight=retained_inflight, kept_pending=kept_pending,
                 dropped_sole=dropped_sole)
        self.affected.append({
            "type": "cancelled",
            "request": rt.request.request_id,
            "at": round(t, 3),
            # 取消时正在读/已读的共同块,保留给其他请求
            "retained_shared_blocks_inflight": retained_inflight,
            # 还没读但其他请求也需要的共同块,继续留在队列里
            "kept_pending_for_others": kept_pending,
            # 只有被取消请求要的块,直接丢弃
            "dropped_sole_blocks": dropped_sole,
            "beneficiaries": beneficiaries,
        })

    # ---- 汇总报告 ----

    def build_report(self, policy: str, runtimes: dict[str, RequestRuntime],
                     makespan: float) -> dict:
        requests = []
        for rt in runtimes.values():
            req = rt.request
            files = []
            for f in rt.resolved.files:
                restored_at = rt.file_restored_at.get(f.file_id)
                files.append({
                    "file_id": f.file_id,
                    "critical": f.critical,
                    "cold": f.cold,
                    "restored": restored_at is not None,
                    "restored_at": round(restored_at, 3) if restored_at is not None else None,
                    "in_time": restored_at is not None and restored_at <= req.deadline,
                    "via_cofetch": rt.file_cofetched.get(f.file_id, False),
                })
            critical = [f for f in files if f["critical"]]
            requests.append({
                "request_id": req.request_id,
                "state": rt.state.value,
                "arrive_at": req.arrive_at,
                "deadline": req.deadline,
                "completed_at": round(rt.completed_at, 3) if rt.completed_at is not None else None,
                "deadline_met": (rt.state == RequestState.COMPLETED
                                 and rt.completed_at is not None
                                 and rt.completed_at <= req.deadline),
                "critical_all_in_time": all(f["in_time"] for f in critical),
                "files": files,
                "missing_files": list(rt.resolved.missing_files),  # 实际缺失文件
            })

        non_cancelled = [r for r in requests if r["state"] != RequestState.CANCELLED.value]
        deadlines_met = sum(1 for r in non_cancelled if r["deadline_met"])
        with_critical = [r for r in non_cancelled
                         if any(f["critical"] for f in r["files"])]
        critical_in_time = sum(1 for r in with_critical if r["critical_all_in_time"])
        cold_files_cofetched = sum(1 for r in requests for f in r["files"]
                                   if f["cold"] and f["via_cofetch"])

        metrics = {
            "makespan": round(makespan, 2),
            "seeks": self.seeks,
            "seek_time": round(self.seek_time, 2),
            "blocks_read": self.blocks_read,
            "blocks_delivered": self.blocks_delivered,
            "blocks_wasted": self.blocks_wasted,
            # 共享顺序读节省:同一块服务多个请求,少读的次数
            "shared_read_savings": self.blocks_delivered - len(self.delivered_blocks),
            "cofetch_blocks_delivered": self.cofetch_delivered,
            "cold_files_cofetched": cold_files_cofetched,
            "deadlines_met": deadlines_met,
            "deadlines_total": len(non_cancelled),
            "critical_requests_in_time": critical_in_time,
            "critical_requests_total": len(with_critical),
            "requests_completed": sum(1 for r in requests if r["state"] == "completed"),
            "requests_expired": sum(1 for r in requests if r["state"] == "expired"),
            "requests_cancelled": sum(1 for r in requests if r["state"] == "cancelled"),
        }
        return {
            "policy": policy,
            "metrics": metrics,
            "requests": requests,
            "affected_requests": self.affected,
            "events": self.events,
        }
