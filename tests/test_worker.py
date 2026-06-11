"""Tests for worker module."""

from unittest.mock import MagicMock, patch

from src.dramatiq_job_starter.worker import Worker, run_worker


class TestWorker:
    """Tests for Worker class."""

    def test_worker_init(self):
        """Test Worker initialization."""
        mock_broker = MagicMock()
        mock_broker.actors = {}

        worker = Worker(
            broker_instance=mock_broker,
            queues=["queue1", "queue2"],
            worker_timeout=1000,
            shutdown_timeout=500,
        )

        assert worker.broker == mock_broker
        assert worker.queues == ["queue1", "queue2"]
        assert worker.worker_timeout == 1000
        assert worker.shutdown_timeout == 500
        assert worker._worker is None
        assert worker._running is False

    def test_worker_stop(self):
        """Test Worker.stop method."""
        mock_broker = MagicMock()
        mock_broker.actors = {}

        worker = Worker(broker_instance=mock_broker)
        worker._running = True

        worker.stop()

        assert worker._running is False


class TestRunWorker:
    """Tests for run_worker function."""

    @patch("src.dramatiq_job_starter.worker.Worker")
    def test_run_worker(self, mock_worker_class):
        """Test run_worker function."""
        mock_broker = MagicMock()
        mock_worker_instance = MagicMock()
        mock_worker_class.return_value = mock_worker_instance

        run_worker(
            mock_broker,
            queues=["queue1"],
            worker_timeout=2000,
            shutdown_timeout=1000,
        )

        mock_worker_class.assert_called_once_with(
            broker_instance=mock_broker,
            queues=["queue1"],
            worker_timeout=2000,
            shutdown_timeout=1000,
        )
        mock_worker_instance.start.assert_called_once()
