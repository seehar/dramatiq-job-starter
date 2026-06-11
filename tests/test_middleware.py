"""Tests for middleware module."""

import time
from unittest.mock import MagicMock, patch

from src.dramatiq_job_starter.middleware import TimingMiddleware, WorkerInfoMiddleware


class TestTimingMiddleware:
    """Tests for TimingMiddleware class."""

    def test_init(self):
        """Test TimingMiddleware initialization."""
        mock_redis = MagicMock()
        middleware = TimingMiddleware(redis_client=mock_redis, namespace="test-ns")
        assert middleware.redis_client == mock_redis
        assert middleware.namespace == "test-ns"
        assert len(middleware.worker_id) == 8
        assert middleware.runtime_data == {}

    def test_init_default_namespace(self):
        """Test TimingMiddleware default namespace."""
        middleware = TimingMiddleware()
        assert middleware.namespace == "dramatiq-result"

    def test_build_result_key(self):
        """Test _build_result_key method."""
        middleware = TimingMiddleware(namespace="test-ns")
        key = middleware._build_result_key("queue", "actor", "msg123")
        assert key == "test-ns:queue:actor:msg123"

    def test_before_process_message(self):
        """Test before_process_message records start time."""
        middleware = TimingMiddleware()
        mock_broker = MagicMock()
        mock_message = MagicMock()
        mock_message.message_id = "msg123"
        mock_message.queue_name = "test_queue"
        mock_message.actor_name = "test_actor"

        middleware.before_process_message(mock_broker, mock_message)

        assert "msg123" in middleware.runtime_data
        runtime = middleware.runtime_data["msg123"]
        assert runtime.queue_name == "test_queue"
        assert runtime.actor_name == "test_actor"
        assert runtime.start_datetime is not None
        assert runtime.start_timestamp_ms > 0

    def test_after_process_message_success_without_redis(self):
        """Test after_process_message on success without Redis."""
        middleware = TimingMiddleware(redis_client=None)
        mock_broker = MagicMock()
        mock_message = MagicMock()
        mock_message.message_id = "msg123"
        mock_message.queue_name = "test_queue"
        mock_message.actor_name = "test_actor"

        middleware.before_process_message(mock_broker, mock_message)
        middleware.after_process_message(mock_broker, mock_message, result="test_result")

        assert "msg123" not in middleware.runtime_data

    def test_after_process_message_success_with_redis(self):
        """Test after_process_message on success with Redis."""
        mock_redis = MagicMock()
        middleware = TimingMiddleware(redis_client=mock_redis)
        mock_broker = MagicMock()
        mock_message = MagicMock()
        mock_message.message_id = "msg123"
        mock_message.queue_name = "test_queue"
        mock_message.actor_name = "test_actor"

        middleware.before_process_message(mock_broker, mock_message)
        middleware.after_process_message(mock_broker, mock_message, result="test_result")

        mock_redis.lpush.assert_called_once()
        mock_redis.ltrim.assert_called_once()
        assert "msg123" not in middleware.runtime_data

    def test_after_process_message_exception(self):
        """Test after_process_message with exception."""
        mock_redis = MagicMock()
        middleware = TimingMiddleware(redis_client=mock_redis)
        mock_broker = MagicMock()
        mock_message = MagicMock()
        mock_message.message_id = "msg123"
        mock_message.queue_name = "test_queue"
        mock_message.actor_name = "test_actor"

        exception = ValueError("test error")
        middleware.before_process_message(mock_broker, mock_message)
        middleware.after_process_message(mock_broker, mock_message, exception=exception)

        mock_redis.lpush.assert_called_once()
        # Data should be cleaned up to prevent memory leak
        assert "msg123" not in middleware.runtime_data

    def test_after_process_message_skip_unknown_message(self):
        """Test after_process_message skips unknown message."""
        middleware = TimingMiddleware()
        mock_broker = MagicMock()
        mock_message = MagicMock()
        mock_message.message_id = "unknown_msg"

        middleware.after_process_message(mock_broker, mock_message, result="test")

        # Should not raise any error

    def test_after_process_message_redis_error(self):
        """Test after_process_message handles Redis error gracefully."""
        mock_redis = MagicMock()
        mock_redis.lpush.side_effect = Exception("Redis error")
        middleware = TimingMiddleware(redis_client=mock_redis)
        mock_broker = MagicMock()
        mock_message = MagicMock()
        mock_message.message_id = "msg123"
        mock_message.queue_name = "test_queue"
        mock_message.actor_name = "test_actor"

        middleware.before_process_message(mock_broker, mock_message)
        # Should not raise exception
        middleware.after_process_message(mock_broker, mock_message, result="test")

    def test_after_nack(self):
        """Test after_nack handles rejected messages."""
        mock_redis = MagicMock()
        middleware = TimingMiddleware(redis_client=mock_redis)
        mock_broker = MagicMock()
        mock_message = MagicMock()
        mock_message.message_id = "msg123"
        mock_message.queue_name = "test_queue"
        mock_message.actor_name = "test_actor"
        mock_message.options = {"exception": ValueError("test error")}

        middleware.before_process_message(mock_broker, mock_message)
        middleware.after_nack(mock_broker, mock_message)

        mock_redis.lpush.assert_called_once()
        assert "msg123" not in middleware.runtime_data

    def test_after_nack_no_exception(self):
        """Test after_nack with no exception info."""
        mock_redis = MagicMock()
        middleware = TimingMiddleware(redis_client=mock_redis)
        mock_broker = MagicMock()
        mock_message = MagicMock()
        mock_message.message_id = "msg123"
        mock_message.queue_name = "test_queue"
        mock_message.actor_name = "test_actor"
        mock_message.options = {}

        middleware.before_process_message(mock_broker, mock_message)
        middleware.after_nack(mock_broker, mock_message)

        mock_redis.lpush.assert_called_once()

    def test_after_nack_skip_unknown_message(self):
        """Test after_nack skips unknown message."""
        middleware = TimingMiddleware()
        mock_broker = MagicMock()
        mock_message = MagicMock()
        mock_message.message_id = "unknown_msg"

        middleware.after_nack(mock_broker, mock_message)

    def test_after_nack_redis_error(self):
        """Test after_nack handles Redis error gracefully."""
        mock_redis = MagicMock()
        mock_redis.lpush.side_effect = Exception("Redis error")
        middleware = TimingMiddleware(redis_client=mock_redis)
        mock_broker = MagicMock()
        mock_message = MagicMock()
        mock_message.message_id = "msg123"
        mock_message.queue_name = "test_queue"
        mock_message.actor_name = "test_actor"
        mock_message.options = {"exception": ValueError("test")}

        middleware.before_process_message(mock_broker, mock_message)
        # Should not raise exception
        middleware.after_nack(mock_broker, mock_message)

    def test_after_skip_message(self):
        """Test after_skip_message cleans up runtime_data."""
        middleware = TimingMiddleware()
        mock_broker = MagicMock()
        mock_message = MagicMock()
        mock_message.message_id = "msg123"

        middleware.before_process_message(mock_broker, mock_message)
        assert "msg123" in middleware.runtime_data

        middleware.after_skip_message(mock_broker, mock_message)
        assert "msg123" not in middleware.runtime_data

    def test_after_skip_message_unknown_message(self):
        """Test after_skip_message with unknown message."""
        middleware = TimingMiddleware()
        mock_broker = MagicMock()
        mock_message = MagicMock()
        mock_message.message_id = "unknown_msg"

        # Should not raise
        middleware.after_skip_message(mock_broker, mock_message)


class TestWorkerInfoMiddleware:
    """Tests for WorkerInfoMiddleware class."""

    def test_init(self):
        """Test WorkerInfoMiddleware initialization."""
        mock_redis = MagicMock()
        middleware = WorkerInfoMiddleware(redis_client=mock_redis)
        assert middleware.redis_client == mock_redis
        assert middleware.heartbeat_interval == 30
        assert middleware.worker_ttl == 120
        assert middleware._running is False
        assert middleware.actors == []

    def test_init_custom_params(self):
        """Test WorkerInfoMiddleware with custom parameters."""
        middleware = WorkerInfoMiddleware(
            heartbeat_interval=15,
            worker_ttl=60,
            worker_id_length=12,
            thread_join_timeout=10,
        )
        assert middleware.heartbeat_interval == 15
        assert middleware.worker_ttl == 60
        assert len(middleware.worker_id) == 12
        assert middleware.thread_join_timeout == 10

    def test_after_worker_boot(self):
        """Test after_worker_boot registers worker and starts heartbeat."""
        mock_redis = MagicMock()
        middleware = WorkerInfoMiddleware(redis_client=mock_redis)
        mock_broker = MagicMock()
        mock_broker.actors = {"actor1": MagicMock(), "actor2": MagicMock()}
        mock_worker = MagicMock()

        middleware.after_worker_boot(mock_broker, mock_worker)

        assert middleware._running is True
        assert middleware._heartbeat_thread is not None
        assert len(middleware.actors) == 2
        assert "actor1" in middleware.actors

        # Cleanup
        middleware._running = False
        if middleware._heartbeat_thread:
            middleware._heartbeat_thread.join(timeout=1)

    def test_after_worker_boot_without_redis(self):
        """Test after_worker_boot gets Redis client from broker."""
        middleware = WorkerInfoMiddleware(redis_client=None)
        mock_broker = MagicMock()
        mock_broker.client = MagicMock()
        mock_broker.actors = {}
        mock_worker = MagicMock()

        middleware.after_worker_boot(mock_broker, mock_worker)

        assert middleware.redis_client == mock_broker.client

        # Cleanup
        middleware._running = False
        if middleware._heartbeat_thread:
            middleware._heartbeat_thread.join(timeout=1)

    def test_before_worker_shutdown(self):
        """Test before_worker_shutdown stops heartbeat and unregisters."""
        mock_redis = MagicMock()
        middleware = WorkerInfoMiddleware(redis_client=mock_redis)
        middleware._running = True
        middleware.worker_id = "test1234"

        mock_broker = MagicMock()
        mock_worker = MagicMock()

        middleware.before_worker_shutdown(mock_broker, mock_worker)

        assert middleware._running is False

    def test_before_worker_shutdown_with_thread(self):
        """Test before_worker_shutdown joins heartbeat thread."""
        mock_redis = MagicMock()
        middleware = WorkerInfoMiddleware(redis_client=mock_redis)
        middleware.worker_id = "test1234"

        # Start a heartbeat thread
        middleware._running = True
        middleware._heartbeat_thread = MagicMock()
        middleware._heartbeat_thread.join = MagicMock()

        mock_broker = MagicMock()
        mock_worker = MagicMock()

        middleware.before_worker_shutdown(mock_broker, mock_worker)

        middleware._heartbeat_thread.join.assert_called_once()

    def test_before_worker_shutdown_without_thread(self):
        """Test before_worker_shutdown without heartbeat thread."""
        middleware = WorkerInfoMiddleware()
        mock_broker = MagicMock()
        mock_worker = MagicMock()

        middleware.before_worker_shutdown(mock_broker, mock_worker)

    def test_register_worker(self):
        """Test _register_worker method."""
        mock_redis = MagicMock()
        middleware = WorkerInfoMiddleware(redis_client=mock_redis)
        middleware.worker_id = "test1234"
        middleware.actors = ["actor1", "actor2"]

        middleware._register_worker()

        mock_redis.zadd.assert_called()
        mock_redis.sadd.assert_called()
        mock_redis.hset.assert_called()
        mock_redis.expire.assert_called()

    def test_register_worker_with_actor_queues(self):
        """Test _register_worker registers actor queues mapping."""
        mock_redis = MagicMock()
        middleware = WorkerInfoMiddleware(redis_client=mock_redis)
        middleware.worker_id = "test1234"
        middleware.actors = ["actor1"]

        # Mock dramatiq.get_broker to return an actor with queue_name
        with patch("src.dramatiq_job_starter.middleware.dramatiq.get_broker") as mock_get_broker:
            mock_broker = MagicMock()
            mock_actor = MagicMock()
            mock_actor.queue_name = "test_queue"
            mock_broker.get_actor.return_value = mock_actor
            mock_get_broker.return_value = mock_broker

            middleware._register_worker()

            # Verify hset was called for actor_queues
            mock_redis.hset.assert_any_call(middleware.key_actor_queues, mapping={"actor1": "test_queue"})

    def test_register_worker_without_redis(self):
        """Test _register_worker skips without Redis."""
        middleware = WorkerInfoMiddleware(redis_client=None)
        # Should not raise
        middleware._register_worker()

    def test_register_worker_redis_error(self):
        """Test _register_worker handles Redis error."""
        mock_redis = MagicMock()
        mock_redis.zadd.side_effect = Exception("Redis error")
        middleware = WorkerInfoMiddleware(redis_client=mock_redis)
        middleware.actors = ["actor1"]

        # Should not raise
        middleware._register_worker()

    def test_unregister_worker(self):
        """Test _unregister_worker method."""
        mock_redis = MagicMock()
        middleware = WorkerInfoMiddleware(redis_client=mock_redis)
        middleware.worker_id = "test1234"

        middleware._unregister_worker()

        mock_redis.zrem.assert_called()
        mock_redis.delete.assert_called()

    def test_unregister_worker_without_redis(self):
        """Test _unregister_worker skips without Redis."""
        middleware = WorkerInfoMiddleware(redis_client=None)
        # Should not raise
        middleware._unregister_worker()

    def test_unregister_worker_redis_error(self):
        """Test _unregister_worker handles Redis error."""
        mock_redis = MagicMock()
        mock_redis.zrem.side_effect = Exception("Redis error")
        middleware = WorkerInfoMiddleware(redis_client=mock_redis)

        # Should not raise
        middleware._unregister_worker()

    def test_send_heartbeat(self):
        """Test _send_heartbeat method."""
        mock_redis = MagicMock()
        middleware = WorkerInfoMiddleware(redis_client=mock_redis)
        middleware.worker_id = "test1234"

        middleware._send_heartbeat()

        mock_redis.zadd.assert_called()
        mock_redis.hset.assert_called()
        mock_redis.expire.assert_called()

    def test_send_heartbeat_cleans_stale_entries(self):
        """Test _send_heartbeat cleans stale ZSET entries."""
        mock_redis = MagicMock()
        middleware = WorkerInfoMiddleware(redis_client=mock_redis, worker_ttl=60)
        middleware.worker_id = "test1234"

        middleware._send_heartbeat()

        # Verify zremrangebyscore was called to clean stale entries
        mock_redis.zremrangebyscore.assert_called_once()

    def test_send_heartbeat_without_redis(self):
        """Test _send_heartbeat skips without Redis."""
        middleware = WorkerInfoMiddleware(redis_client=None)
        # Should not raise
        middleware._send_heartbeat()

    def test_send_heartbeat_redis_error(self):
        """Test _send_heartbeat handles Redis error."""
        mock_redis = MagicMock()
        mock_redis.zadd.side_effect = Exception("Redis error")
        middleware = WorkerInfoMiddleware(redis_client=mock_redis)

        # Should not raise
        middleware._send_heartbeat()

    def test_heartbeat_loop_exception_handling(self):
        """Test _heartbeat_loop handles exceptions."""
        middleware = WorkerInfoMiddleware()
        middleware._running = True

        # Make _send_heartbeat raise an exception
        with patch.object(middleware, "_send_heartbeat", side_effect=Exception("Test error")):
            # The loop should catch the exception and stop
            middleware._heartbeat_loop()

        assert middleware._running is False
