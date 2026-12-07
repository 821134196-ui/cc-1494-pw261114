"""基础数据模型:磁盘、备份目录、恢复请求。"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class RequestState(str, Enum):
    PENDING = "pending"        # 尚未到达
    ACTIVE = "active"          # 正在恢复
    COMPLETED = "completed"    # 全部文件已恢复(可能晚于截止时间)
    EXPIRED = "expired"        # 超过截止时间仍未完成,放弃剩余块
    CANCELLED = "cancelled"    # 被取消


class RequestMode(str, Enum):
    NORMAL = "normal"                  # 正常:取全部剩余块
    CRITICAL_ONLY = "critical_only"    # 接近截止:只能先取关键文件


@dataclass(frozen=True)
class DiskGeometry:
    """磁盘模型:顺序读便宜,随机寻道贵。"""
    num_blocks: int = 128
    transfer_time: float = 1.0    # 每块传输时间
    seek_base: float = 6.0        # 一次寻道的固定代价
    seek_per_block: float = 0.05  # 寻道距离的附加代价

    def seek_cost(self, head: int, target: int) -> float:
        if head == target:
            return 0.0            # 顺序继续读,无需寻道
        return self.seek_base + self.seek_per_block * abs(target - head)


@dataclass(frozen=True)
class FileEntry:
    """备份目录中的一个文件:它占用的磁盘块,以及是否为冷文件(位于冷区、访问稀少)。"""
    file_id: str
    blocks: tuple[int, ...]
    cold: bool = False


@dataclass(frozen=True)
class ManifestEntry:
    file_id: str
    critical: bool = False        # 关键文件:接近截止时优先恢复


@dataclass(frozen=True)
class RestoreRequest:
    request_id: str
    arrive_at: float
    deadline: float
    entries: tuple[ManifestEntry, ...]


@dataclass(frozen=True)
class Cancellation:
    at: float
    request_id: str
