"""读调度阶段:决定磁盘下一个连续读批次。

两种策略:
- SequentialScheduler  磁盘顺序优先:总是从磁头位置向后取最近的需求块,
  多个请求共享同一段顺序读;磁头附近的冷文件块顺带一起取。
- DeadlineScheduler    按完成期限插队:剩余时间不足以读完关键文件的请求
  进入 CRITICAL_ONLY 模式(只能先取关键文件),其关键块插队优先读,
  付出额外寻道代价;没有紧急请求时退化为顺序优先。
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .manifest import ResolvedManifest
from .model import DiskGeometry, RequestMode, RequestState, RestoreRequest


@dataclass
class RequestRuntime:
    """一个恢复请求的运行时状态(归引擎所有,调度器只读/调模式)。"""
    request: RestoreRequest
    resolved: ResolvedManifest
    state: RequestState = RequestState.PENDING
    mode: RequestMode = RequestMode.NORMAL
    remaining: set[int] = field(default_factory=set)           # 还没读到的块
    critical_remaining: set[int] = field(default_factory=set)  # 还没读到的关键块
    cold_remaining: set[int] = field(default_factory=set)      # 还没读到的冷块
    file_remaining: dict[str, set[int]] = field(default_factory=dict)
    block_to_file: dict[int, str] = field(default_factory=dict)
    file_restored_at: dict[str, float] = field(default_factory=dict)
    file_cofetched: dict[str, bool] = field(default_factory=dict)
    completed_at: float | None = None

    @classmethod
    def build(cls, request: RestoreRequest, resolved: ResolvedManifest) -> "RequestRuntime":
        rt = cls(request=request, resolved=resolved)
        rt.remaining = resolved.all_blocks
        rt.critical_remaining = resolved.critical_blocks
        rt.cold_remaining = resolved.cold_blocks
        for f in resolved.files:
            rt.file_remaining[f.file_id] = set(f.blocks)
            for b in f.blocks:
                rt.block_to_file.setdefault(b, f.file_id)
        return rt

    def servable_blocks(self) -> set[int]:
        """当前允许调度的块:CRITICAL_ONLY 模式下只剩关键块。"""
        if self.state != RequestState.ACTIVE:
            return set()
        if self.mode == RequestMode.CRITICAL_ONLY:
            return set(self.critical_remaining)
        return set(self.remaining)


@dataclass
class ReadBatch:
    """一次连续读:[start, end] 全部物理由磁盘读出,deliver 指明每块给谁。"""
    start: int
    end: int                              # 含
    deliver: dict[int, list[str]]         # 块 -> 等待该块的请求 id
    cofetch_blocks: set[int]              # 其中属于"顺带一起取冷文件"的块
    reason: str

    @property
    def num_blocks(self) -> int:
        return self.end - self.start + 1


class SequentialScheduler:
    """磁盘顺序优先:磁头继续向前,取最近的需求块,跨请求共享顺序读。"""

    name = "sequential"

    def __init__(self, cofetch_window: int = 12):
        self.cofetch_window = cofetch_window  # 磁头后方多少块内的冷块值得一起取

    def update_modes(self, now: float, runtimes: dict[str, RequestRuntime], geom: DiskGeometry) -> None:
        return  # 顺序策略不区分关键/非关键

    def pick_targets(self, now: float, runtimes: dict[str, RequestRuntime],
                     geom: DiskGeometry) -> tuple[set[int], str]:
        targets: set[int] = set()
        for rt in runtimes.values():
            targets |= rt.servable_blocks()
        return targets, "sequential"

    def plan(self, now: float, head: int, runtimes: dict[str, RequestRuntime],
             geom: DiskGeometry) -> ReadBatch | None:
        self.update_modes(now, runtimes, geom)
        targets, reason = self.pick_targets(now, runtimes, geom)
        if not targets:
            return None
        # 顺序优先:能顺着磁头读就顺着读,否则取磁头后方最近的,再否则回卷到最小块号
        ahead = [b for b in targets if b >= head]
        start = head if head in targets else (min(ahead) if ahead else min(targets))
        run = [start]
        while run[-1] + 1 in targets:
            run.append(run[-1] + 1)
        deliver: dict[int, list[str]] = {}
        for b in run:
            owners = [rid for rid, rt in runtimes.items() if b in rt.servable_blocks()]
            if owners:
                deliver[b] = owners
        end = run[-1]
        # 一起取冷文件:磁头附近(窗口内)的冷块顺带读掉,省得以后专门为它寻道。
        # 即使冷块属于 CRITICAL_ONLY 模式请求(已暂缓),顺路取也比以后专门取便宜。
        cofetch: set[int] = set()
        cold_hits: dict[int, list[str]] = {}
        for rid, rt in runtimes.items():
            if rt.state != RequestState.ACTIVE:
                continue
            for b in rt.cold_remaining:
                if end < b <= end + self.cofetch_window:
                    cold_hits.setdefault(b, []).append(rid)
        if cold_hits:
            for b, owners in cold_hits.items():
                slot = deliver.setdefault(b, [])
                for rid in owners:
                    if rid not in slot:
                        slot.append(rid)
                cofetch.add(b)
            end = max(end, max(cold_hits))
        return ReadBatch(start=start, end=end, deliver=deliver,
                         cofetch_blocks=cofetch, reason=reason)


class DeadlineScheduler(SequentialScheduler):
    """按完成期限插队:快赶不上截止时间的请求只取关键文件,关键块插队先读。"""

    name = "deadline"

    def __init__(self, cofetch_window: int = 12, deadline_margin: float = 25.0):
        super().__init__(cofetch_window)
        self.deadline_margin = deadline_margin  # 剩余时间低于该余量即进入只取关键文件模式

    def update_modes(self, now: float, runtimes: dict[str, RequestRuntime], geom: DiskGeometry) -> None:
        for rt in runtimes.values():
            if rt.state != RequestState.ACTIVE:
                continue
            if rt.mode == RequestMode.CRITICAL_ONLY and not rt.critical_remaining:
                rt.mode = RequestMode.NORMAL  # 关键文件已取完,恢复正常取剩余块
                continue
            if not rt.critical_remaining:
                continue
            estimate = len(rt.critical_remaining) * geom.transfer_time + geom.seek_base
            slack = rt.request.deadline - now - estimate
            if slack < self.deadline_margin:
                rt.mode = RequestMode.CRITICAL_ONLY  # 接近截止:只能先取关键文件

    def pick_targets(self, now: float, runtimes: dict[str, RequestRuntime],
                     geom: DiskGeometry) -> tuple[set[int], str]:
        urgent = [rt for rt in runtimes.values()
                  if rt.state == RequestState.ACTIVE
                  and rt.mode == RequestMode.CRITICAL_ONLY
                  and rt.critical_remaining]
        if urgent:
            # 最紧急(截止最早)的请求插队,只读它的关键块
            rt = min(urgent, key=lambda r: r.request.deadline)
            return set(rt.critical_remaining), f"deadline-preempt({rt.request.request_id})"
        return super().pick_targets(now, runtimes, geom)
