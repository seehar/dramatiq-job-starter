"""Tests for models module."""

import json
from datetime import datetime

from src.dramatiq_job_starter.models import (
    ErrorInfo,
    ResultData,
    RuntimeInfo,
    TaskMetadata,
    WorkerInfo,
)


class TestRuntimeInfo:
    """Tests for RuntimeInfo dataclass."""

    def test_create_runtime_info(self):
        """Test creating RuntimeInfo instance."""
        start_dt = datetime.now()
        info = RuntimeInfo(
            start_datetime=start_dt,
            start_timestamp_ms=1000000,
            queue_name="test_queue",
            actor_name="test_actor",
            worker_id="worker123",
        )
        assert info.start_datetime == start_dt
        assert info.queue_name == "test_queue"
        assert info.actor_name == "test_actor"
        assert info.worker_id == "worker123"
        assert info.end_datetime is None
        assert info.duration_ms == 0
        assert info.exception is None


class TestTaskMetadata:
    """Tests for TaskMetadata dataclass."""

    def test_create_task_metadata(self):
        """Test creating TaskMetadata instance."""
        metadata = TaskMetadata(
            start_datetime="2026-01-01T00:00:00",
            end_datetime="2026-01-01T00:00:01",
            duration_ms=1000,
            queue_name="test_queue",
            actor_name="test_actor",
            worker_id="worker123",
        )
        assert metadata.duration_ms == 1000
        assert metadata.queue_name == "test_queue"

    def test_from_runtime_info(self):
        """Test creating TaskMetadata from RuntimeInfo."""
        start_dt = datetime.now()
        runtime = RuntimeInfo(
            start_datetime=start_dt,
            start_timestamp_ms=1000000,
            queue_name="test_queue",
            actor_name="test_actor",
            worker_id="worker123",
        )
        runtime.end_datetime = datetime.now()
        runtime.duration_ms = 500

        metadata = TaskMetadata.from_runtime_info(runtime)
        assert metadata.queue_name == "test_queue"
        assert metadata.duration_ms == 500

    def test_to_dict(self):
        """Test converting TaskMetadata to dict."""
        metadata = TaskMetadata(
            start_datetime="2026-01-01T00:00:00",
            end_datetime="2026-01-01T00:00:01",
            duration_ms=1000,
            queue_name="test_queue",
            actor_name="test_actor",
            worker_id="worker123",
        )
        d = metadata.to_dict()
        assert "start_datetime" in d
        assert "duration_ms" in d

    def test_to_json(self):
        """Test converting TaskMetadata to JSON."""
        metadata = TaskMetadata(
            start_datetime="2026-01-01T00:00:00",
            end_datetime="2026-01-01T00:00:01",
            duration_ms=1000,
            queue_name="test_queue",
            actor_name="test_actor",
            worker_id="worker123",
        )
        j = metadata.to_json()
        data = json.loads(j)
        assert data["duration_ms"] == 1000


class TestErrorInfo:
    """Tests for ErrorInfo dataclass."""

    def test_create_error_info(self):
        """Test creating ErrorInfo instance."""
        error = ErrorInfo(type="ValueError", message="Invalid value")
        assert error.type == "ValueError"
        assert error.message == "Invalid value"

    def test_to_dict(self):
        """Test converting ErrorInfo to dict."""
        error = ErrorInfo(type="ValueError", message="Invalid value")
        d = error.to_dict()
        assert d["type"] == "ValueError"

    def test_to_json(self):
        """Test converting ErrorInfo to JSON."""
        error = ErrorInfo(type="ValueError", message="Invalid value")
        j = error.to_json()
        data = json.loads(j)
        assert data["message"] == "Invalid value"


class TestResultData:
    """Tests for ResultData dataclass."""

    def test_create_result_data_success(self):
        """Test creating ResultData for successful result."""
        metadata = TaskMetadata(
            start_datetime="2026-01-01T00:00:00",
            end_datetime="2026-01-01T00:00:01",
            duration_ms=1000,
            queue_name="test_queue",
            actor_name="test_actor",
            worker_id="worker123",
        )
        result = ResultData(result={"key": "value"}, metadata=metadata)
        assert result.result == {"key": "value"}
        assert result.error is None

    def test_create_result_data_error(self):
        """Test creating ResultData for error result."""
        metadata = TaskMetadata(
            start_datetime="2026-01-01T00:00:00",
            end_datetime="2026-01-01T00:00:01",
            duration_ms=1000,
            queue_name="test_queue",
            actor_name="test_actor",
            worker_id="worker123",
        )
        error = ErrorInfo(type="ValueError", message="Invalid value")
        result = ResultData(result=None, error=error, metadata=metadata)
        assert result.result is None
        assert result.error.type == "ValueError"

    def test_to_dict(self):
        """Test converting ResultData to dict."""
        metadata = TaskMetadata(
            start_datetime="2026-01-01T00:00:00",
            end_datetime="2026-01-01T00:00:01",
            duration_ms=1000,
            queue_name="test_queue",
            actor_name="test_actor",
            worker_id="worker123",
        )
        result = ResultData(result="test", metadata=metadata)
        d = result.to_dict()
        assert "result" in d
        assert "metadata" in d
        assert "error" in d

    def test_to_json(self):
        """Test converting ResultData to JSON."""
        metadata = TaskMetadata(
            start_datetime="2026-01-01T00:00:00",
            end_datetime="2026-01-01T00:00:01",
            duration_ms=1000,
            queue_name="test_queue",
            actor_name="test_actor",
            worker_id="worker123",
        )
        result = ResultData(result="test", metadata=metadata)
        j = result.to_json()
        data = json.loads(j)
        assert data["result"] == "test"


class TestWorkerInfo:
    """Tests for WorkerInfo dataclass."""

    def test_create_worker_info(self):
        """Test creating WorkerInfo instance."""
        info = WorkerInfo(
            id="worker123",
            hostname="localhost",
            pid=12345,
            started_at=1000000,
            last_heartbeat=1000000,
            actors=["actor1", "actor2"],
        )
        assert info.id == "worker123"
        assert len(info.actors) == 2

    def test_to_mapping(self):
        """Test converting WorkerInfo to Redis HASH mapping."""
        info = WorkerInfo(
            id="worker123",
            hostname="localhost",
            pid=12345,
            started_at=1000000,
            last_heartbeat=1000000,
            actors=["actor1", "actor2"],
        )
        mapping = info.to_mapping()
        assert "id" in mapping
        assert "hostname" in mapping
        assert "actors" in mapping
        assert isinstance(mapping["actors"], str)
