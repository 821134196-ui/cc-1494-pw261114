"""调度引擎:驱动磁盘,处理请求到达 / 取消 / 过期,把读到的块分发给各请求。

取消处理:一个批次读到一半遇到取消时,批次被截断 ——
- 已读出的共同块照常分发给其他请求(为其他请求保留);
- 还没读的共同块留在队列里继续为其他请求服务;
- 只有被取消请求自己要的块被丢弃。
"""
from __future__ import annotations

from .manifest import ResolvedManifest
from .model import Cancellation, DiskGeometry, RequestMode, RequestState, RestoreRequest
from .publisher import ResultPublisher
from .scheduler import ReadBatch, RequestRuntime


class Engine:
    def __init__(self, geometry: DiskGeometry, scheduler, publisher: ResultPublisher):
        self.geom = geometry
        self.scheduler = scheduler
        self.publisher = publisher
        self.deliveries: list[tuple[float, int, str]] = []  # (时刻, 块, 请求)

    def run(self, requests: list[RestoreRequest],
            resolved: dict[str, ResolvedManifest],
            cancellations: list[Cancellation]) -> dict:
        runtimes = {r.request_id: RequestRuntime.build(r, resolved[r.request_id])
                    for r in requests}
        arrivals = sorted(requests, key=lambda r: r.arrive_at)
        cancels = sorted(cancellations, key=lambda c: c.at)
        now, head = 0.0, 0
        self.publisher.log(0.0, "sim-start", policy=self.scheduler.name)

        while True:
            # 1. 请求到达
            for req in arrivals:
                rt = runtimes[req.request_id]
                if rt.state == RequestState.PENDING and req.arrive_at <= now:
                    rt.state = RequestState.ACTIVE
                    self.publisher.log(now, "request-arrived", request=req.request_id)
                    if not rt.remaining:
                        self._complete(rt, now)  # 清单里全是缺失文件,直接结束
            # 2. 取消(正在读的共同块为其他请求保留)
            for c in cancels:
                rt = runtimes[c.request_id]
                if c.at <= now and rt.state == RequestState.ACTIVE:
                    self._cancel(rt, now, runtimes)
            # 3. 过期:截止时间到了还没恢复完
            for rt in runtimes.values():
                if rt.state == RequestState.ACTIVE and now >= rt.request.deadline:
                    self._expire(rt, now)
            # 4. 没有活动请求:快进到下一个到达,或结束
            if not any(rt.state == RequestState.ACTIVE for rt in runtimes.values()):
                future = [r.arrive_at for r in arrivals
                          if runtimes[r.request_id].state == RequestState.PENDING]
                if not future:
                    break
                now = min(future)
                continue
            # 5. 规划并执行下一个读批次
            batch = self.scheduler.plan(now, head, runtimes, self.geom)
            if batch is None:
                break  # 理论上不会发生:活动请求必有可调度的块
            now, head = self._execute(batch, now, head, runtimes, cancels)

        self.publisher.log(now, "sim-end")
        return self.publisher.build_report(self.scheduler.name, runtimes, now)

    # ---- 批次执行 ----

    def _execute(self, batch: ReadBatch, now: float, head: int,
                 runtimes: dict[str, RequestRuntime],
                 cancels: list[Cancellation]) -> tuple[float, int]:
        geom = self.geom
        seek = geom.seek_cost(head, batch.start)
        first_block_at = now + seek
        blocks = list(range(batch.start, batch.end + 1))
        # 批次进行中最早的取消(只考虑仍活动的请求)
        t_cancel = min((c.at for c in cancels
                        if c.at > now
                        and runtimes[c.request_id].state == RequestState.ACTIVE),
                       default=None)
        n = len(blocks)
        truncated = False
        if t_cancel is not None:
            done_by = int((t_cancel - first_block_at) // geom.transfer_time)
            if done_by < n:
                n = max(done_by, 0)
                truncated = True
        t = first_block_at
        for b in blocks[:n]:
            t += geom.transfer_time
            self._deliver(b, t, batch, runtimes)
        self.publisher.on_batch(now, batch, seek, read_blocks=n,
                                truncated=truncated,
                                t_end=t_cancel if truncated else t)
        if truncated:
            # 截断:已读的 n 块保留分发,剩余块留在各请求的 remaining 里等重新调度
            return t_cancel, batch.start + n
        return t, batch.end + 1

    def _deliver(self, block: int, t: float, batch: ReadBatch,
                 runtimes: dict[str, RequestRuntime]) -> None:
        recipients = 0
        for rid in batch.deliver.get(block, []):
            rt = runtimes[rid]
            if rt.state != RequestState.ACTIVE or block not in rt.remaining:
                continue
            recipients += 1
            cofetch = block in batch.cofetch_blocks
            rt.remaining.discard(block)
            rt.critical_remaining.discard(block)
            rt.cold_remaining.discard(block)
            file_id = rt.block_to_file.get(block)
            if file_id is not None:
                rt.file_remaining[file_id].discard(block)
                if cofetch:
                    rt.file_cofetched[file_id] = True
                if not rt.file_remaining[file_id]:
                    rt.file_restored_at[file_id] = t
                    self.publisher.on_file_restored(t, rid, file_id, cofetch)
            self.deliveries.append((t, block, rid))
            self.publisher.on_block_delivered(t, block, rid, cofetch)
            if not rt.remaining:
                self._complete(rt, t)
        if recipients == 0:
            self.publisher.on_block_wasted(t, block)

    # ---- 请求状态迁移 ----

    def _complete(self, rt: RequestRuntime, t: float) -> None:
        rt.state = RequestState.COMPLETED
        rt.completed_at = t
        rt.mode = RequestMode.NORMAL
        self.publisher.on_request_completed(t, rt)

    def _cancel(self, rt: RequestRuntime, now: float,
                runtimes: dict[str, RequestRuntime]) -> None:
        rt.state = RequestState.CANCELLED
        others = [o for o in runtimes.values()
                  if o.state == RequestState.ACTIVE and o is not rt]
        others_blocks: set[int] = set()
        for o in others:
            others_blocks |= o.remaining
        kept_pending = sorted(rt.remaining & others_blocks)    # 共同块:为其他请求保留
        dropped_sole = sorted(rt.remaining - others_blocks)    # 独占块:丢弃
        # 已经读到、同时分发给其他仍活动请求的共同块
        delivered_map: dict[int, set[str]] = {}
        for (_, b, rid) in self.deliveries:
            delivered_map.setdefault(b, set()).add(rid)
        active_ids = {o.request.request_id for o in others}
        retained_inflight = sorted(
            b for b, rids in delivered_map.items()
            if rt.request.request_id in rids and rids & active_ids)
        self.publisher.on_request_cancelled(
            now, rt, retained_inflight, kept_pending, dropped_sole,
            sorted(active_ids))

    def _expire(self, rt: RequestRuntime, now: float) -> None:
        rt.state = RequestState.EXPIRED
        undelivered = sorted(fid for fid, rem in rt.file_remaining.items() if rem)
        critical_missed = sorted(f.file_id for f in rt.resolved.files
                                 if f.critical and rt.file_remaining.get(f.file_id))
        self.publisher.on_request_expired(now, rt, undelivered, critical_missed)
