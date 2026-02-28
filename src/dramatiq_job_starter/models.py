"""任务执行相关的数据模型"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any


@dataclass
class RuntimeInfo:
    """任务运行时信息（中间件内部使用）"""

    start_datetime: datetime  # 开始时间
    start_timestamp_ms: int  # 开始时间戳（毫秒）
    queue_name: str  # 队列名称
    actor_name: str  # Actor 名称
    worker_id: str  # Worker ID
    end_datetime: datetime | None = None  # 结束时间
    duration_ms: int = 0  # 持续时间（毫秒）
    exception: str | None = None  # 异常信息


@dataclass
class TaskMetadata:
    """任务执行元数据"""

    start_datetime: str  # 开始时间（ISO 格式）
    end_datetime: str  # 结束时间（ISO 格式）
    duration_ms: int  # 持续时间（毫秒）
    queue_name: str  # 队列名称
    actor_name: str  # Actor 名称
    worker_id: str  # Worker ID
    exception: str | None = None  # 异常信息（如果有）

    @classmethod
    def from_runtime_info(cls, runtime: RuntimeInfo) -> TaskMetadata:
        """从 RuntimeInfo 创建 TaskMetadata 实例"""
        return cls(
            start_datetime=runtime.start_datetime.isoformat(),
            end_datetime=runtime.end_datetime.isoformat() if runtime.end_datetime else "",
            duration_ms=runtime.duration_ms,
            queue_name=runtime.queue_name,
            actor_name=runtime.actor_name,
            worker_id=runtime.worker_id,
            exception=runtime.exception,
        )

    def to_dict(self) -> dict[str, Any]:
        """转换为字典"""
        return asdict(self)

    def to_json(self) -> str:
        """转换为 JSON 字符串"""
        return json.dumps(self.to_dict())


@dataclass
class ErrorInfo:
    """错误信息"""

    type: str  # 错误类型
    message: str  # 错误消息

    def to_dict(self) -> dict[str, Any]:
        """转换为字典"""
        return asdict(self)

    def to_json(self) -> str:
        """转换为 JSON 字符串"""
        return json.dumps(self.to_dict())


@dataclass
class ResultData:
    """任务执行结果数据"""

    metadata: TaskMetadata  # 任务元数据
    result: Any = None  # 执行结果
    error: ErrorInfo | None = None  # 错误信息（如果有）

    def to_dict(self) -> dict[str, Any]:
        """转换为字典"""
        return {
            "result": self.result,
            "error": self.error.to_dict() if self.error else None,
            "metadata": self.metadata.to_dict(),
        }

    def to_json(self) -> str:
        """转换为 JSON 字符串"""
        return json.dumps(self.to_dict())


@dataclass
class WorkerInfo:
    """Worker 详细信息"""

    id: str  # Worker ID
    hostname: str  # 主机名
    pid: int  # 进程 ID
    started_at: int  # 启动时间戳（毫秒）
    last_heartbeat: int  # 最后心跳时间戳（毫秒）
    actors: list[str]  # Actor 列表

    def to_mapping(self) -> dict[str, str]:
        """转换为 Redis HASH mapping"""
        return {k: json.dumps(v) if k == "actors" else str(v) for k, v in asdict(self).items()}
