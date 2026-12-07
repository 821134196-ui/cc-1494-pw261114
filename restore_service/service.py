"""恢复服务:把依赖清单、读调度、结果发布串成完整链路。"""
from __future__ import annotations

from .engine import Engine
from .manifest import ManifestService
from .model import Cancellation, DiskGeometry, FileEntry, RestoreRequest
from .publisher import ResultPublisher
from .scheduler import SequentialScheduler


class RestoreService:
    def __init__(self, catalog: dict[str, FileEntry],
                 geometry: DiskGeometry | None = None,
                 scheduler=None):
        self.geometry = geometry or DiskGeometry()
        self.scheduler = scheduler or SequentialScheduler()
        self.manifests = ManifestService(catalog)

    def restore(self, requests: list[RestoreRequest],
                cancellations: list[Cancellation] | None = None) -> dict:
        # 1. 依赖清单:解析每个请求要读哪些块、哪些文件实际缺失
        resolved = self.manifests.resolve_all(requests)
        # 2. 读调度 + 执行:共享顺序读 / 期限插队 / 取消时保留共同块
        publisher = ResultPublisher()
        engine = Engine(self.geometry, self.scheduler, publisher)
        # 3. 结果发布:引擎执行过程中持续向 publisher 投递事件,最后汇总报告
        return engine.run(requests, resolved, cancellations or [])
