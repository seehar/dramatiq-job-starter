"""Tests for broker module."""

from unittest.mock import MagicMock, patch

from src.dramatiq_job_starter.broker import ReadableRedisBackend, init_broker


class TestReadableRedisBackend:
    """Tests for ReadableRedisBackend class."""

    def test_build_message_key(self):
        """Test building message key."""
        backend = ReadableRedisBackend(host="localhost", port=6379, db=0)
        backend.namespace = "dramatiq-result"

        mock_message = MagicMock()
        mock_message.queue_name = "test_queue"
        mock_message.actor_name = "test_actor"
        mock_message.message_id = "msg123"

        key = backend.build_message_key(mock_message)

        assert key == "dramatiq-result:test_queue:test_actor:msg123"


class TestInitBroker:
    """Tests for init_broker function."""

    @patch("src.dramatiq_job_starter.broker.dramatiq.set_broker")
    @patch("src.dramatiq_job_starter.broker.RedisBroker")
    @patch("src.dramatiq_job_starter.broker.Redis")
    def test_init_broker_basic(self, mock_redis, mock_broker_class, mock_set_broker):
        """Test basic broker initialization."""
        mock_redis_client = MagicMock()
        mock_redis.return_value = mock_redis_client
        mock_broker = MagicMock()
        mock_broker_class.return_value = mock_broker

        broker = init_broker(
            redis_host="localhost",
            redis_port=6379,
            redis_db=0,
            redis_db_result=1,
        )

        assert broker == mock_broker
        mock_set_broker.assert_called_once_with(mock_broker)

    @patch("src.dramatiq_job_starter.broker.dramatiq.set_broker")
    @patch("src.dramatiq_job_starter.broker.RedisBroker")
    @patch("src.dramatiq_job_starter.broker.Redis")
    def test_init_broker_with_custom_middleware(self, mock_redis, mock_broker_class, mock_set_broker):
        """Test broker initialization with custom middleware."""
        mock_redis_client = MagicMock()
        mock_redis.return_value = mock_redis_client
        mock_broker = MagicMock()
        mock_broker_class.return_value = mock_broker

        custom_middleware = [MagicMock()]

        broker = init_broker(custom_middleware=custom_middleware)

        assert broker == mock_broker
        # Verify custom middleware was added
        mock_broker.add_middleware.assert_called()
