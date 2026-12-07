"""依赖清单阶段:把恢复请求的文件清单解析成磁盘块需求。

- 对照备份目录解析每个文件 -> 实际要读的块列表
- 清单里有、备份目录里没有的文件,记为"实际缺失文件"
- 关键文件的块单独标出,供接近截止时"先取关键文件"使用
- 冷文件(目录中标记为冷存储)的块单独标出,供顺序扫盘时"一起取"
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .model import FileEntry, RestoreRequest


@dataclass
class ResolvedFile:
    file_id: str
    critical: bool
    cold: bool
    blocks: tuple[int, ...]


@dataclass
class ResolvedManifest:
    request_id: str
    files: list[ResolvedFile] = field(default_factory=list)
    missing_files: list[str] = field(default_factory=list)  # 实际缺失文件

    @property
    def all_blocks(self) -> set[int]:
        return {b for f in self.files for b in f.blocks}

    @property
    def critical_blocks(self) -> set[int]:
        return {b for f in self.files if f.critical for b in f.blocks}

    @property
    def cold_blocks(self) -> set[int]:
        return {b for f in self.files if f.cold for b in f.blocks}


class ManifestService:
    """依赖清单服务:对照备份目录解析每个恢复请求的清单。"""

    def __init__(self, catalog: dict[str, FileEntry]):
        self.catalog = catalog

    def resolve_all(self, requests: list[RestoreRequest]) -> dict[str, ResolvedManifest]:
        resolved: dict[str, ResolvedManifest] = {}
        for req in requests:
            manifest = ResolvedManifest(request_id=req.request_id)
            for entry in req.entries:
                file_entry = self.catalog.get(entry.file_id)
                if file_entry is None:
                    # 清单引用了备份目录里不存在的文件 -> 实际缺失
                    manifest.missing_files.append(entry.file_id)
                    continue
                manifest.files.append(ResolvedFile(
                    file_id=entry.file_id,
                    critical=entry.critical,
                    cold=file_entry.cold,
                    blocks=file_entry.blocks,
                ))
            resolved[req.request_id] = manifest
        return resolved
