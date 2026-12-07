"""小样本工作负载:6 个恢复请求共享一块 128 块的磁盘。

布局特点:
- base-os / lib-common / db-shard 被多个请求共享 -> 可共享顺序读
- cold-arc-1 / cold-arc-2 是冷文件,躺在磁盘冷区(高块号)-> 适合顺路一起取
- R2、R5 截止时间很紧且有关键文件 -> 检验"先取关键文件"
- R4 在 t=15 被取消 -> 检验取消时共同块保留
- idx-legacy / ghost-file-* 不在备份目录里 -> 检验实际缺失文件记录
"""
from __future__ import annotations

from .model import Cancellation, FileEntry, ManifestEntry, RestoreRequest


def _blocks(a: int, b: int) -> tuple[int, ...]:
    return tuple(range(a, b + 1))


def build_catalog() -> dict[str, FileEntry]:
    entries = [
        FileEntry("base-os", _blocks(8, 15)),                    # 共享:R1 R2 R3 R4
        FileEntry("lib-common", _blocks(16, 21)),                # 共享:R1 R3 R4
        FileEntry("cfg-a", _blocks(24, 25)),                     # R2 关键
        FileEntry("app-a", _blocks(30, 37)),                     # R1
        FileEntry("app-a-data", _blocks(40, 47)),                # R1
        FileEntry("db-shard", _blocks(50, 61)),                  # 共享:R2(关键) R3
        FileEntry("idx-a", _blocks(64, 67)),                     # R3
        FileEntry("media-a", _blocks(70, 79)),                   # R4 独占(取消后应被丢弃)
        FileEntry("snap-meta", _blocks(84, 85)),                 # R5 关键
        FileEntry("snap-data", _blocks(86, 95)),                 # R5
        FileEntry("toolchain", _blocks(96, 99)),                 # R6
        FileEntry("cold-arc-1", _blocks(108, 113), cold=True),   # R1 冷文件
        FileEntry("cold-arc-2", _blocks(118, 123), cold=True),   # R6 冷文件
    ]
    return {e.file_id: e for e in entries}


def build_requests() -> list[RestoreRequest]:
    E = ManifestEntry
    return [
        RestoreRequest("R1", arrive_at=0, deadline=400, entries=(
            E("base-os"), E("lib-common"), E("app-a"), E("app-a-data"), E("cold-arc-1"))),
        RestoreRequest("R2", arrive_at=0, deadline=70, entries=(
            E("base-os"), E("cfg-a", critical=True), E("db-shard", critical=True))),
        RestoreRequest("R3", arrive_at=0, deadline=160, entries=(
            E("base-os"), E("lib-common"), E("db-shard"), E("idx-a"),
            E("idx-legacy"))),  # <- 目录里不存在:实际缺失
        RestoreRequest("R4", arrive_at=0, deadline=260, entries=(
            E("base-os"), E("lib-common"), E("media-a"))),
        RestoreRequest("R5", arrive_at=20, deadline=48, entries=(
            E("snap-meta", critical=True), E("snap-data"))),
        RestoreRequest("R6", arrive_at=30, deadline=500, entries=(
            E("toolchain"), E("cold-arc-2"),
            E("ghost-file-1"), E("ghost-file-2"))),  # <- 目录里不存在:实际缺失
    ]


def build_cancellations() -> list[Cancellation]:
    # R4 在 t=15 被取消:此刻 base-os 的共同块正在读,应保留给 R1/R2/R3
    return [Cancellation(at=15.0, request_id="R4")]
