"""Tests for worker module."""

import signal
import threading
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

    def test_worker_init_defaults(self):
        """Test Worker initialization with defaults."""
        mock_broker = MagicMock()
        worker = Worker(broker_instance=mock_broker)

        assert worker.queues is None
        assert worker.worker_timeout == 3600000
        assert worker.shutdown_timeout == 60000

    def test_worker_stop(self):
        """Test Worker.stop method."""
        mock_broker = MagicMock()
        mock_broker.actors = {}

        worker = Worker(broker_instance=mock_broker)
        worker._running = True

        worker.stop()

        assert worker._running is False

    def test_signal_handler_running(self):
        """Test _signal_handler when running."""
        mock_broker = MagicMock()
        worker = Worker(broker_instance=mock_broker)
        worker._running = True

        worker._signal_handler(signal.SIGINT, None)

        assert worker._running is False

    def test_signal_handler_not_running(self):
        """Test _signal_handler when not running."""
        mock_broker = MagicMock()
        worker = Worker(broker_instance=mock_broker)
        worker._running = False

        # Should not raise
        worker._signal_handler(signal.SIGINT, None)
        assert worker._running is False

    @patch("src.dramatiq_job_starter.worker.dramatiq.Worker")
    @patch("src.dramatiq_job_starter.worker.time.sleep")
    def test_start_with_queues(self, mock_sleep, mock_worker_class):
        """Test Worker.start with specified queues."""
        mock_broker = MagicMock()
        mock_broker.actors = {}
        mock_worker_instance = MagicMock()
        mock_worker_class.return_value = mock_worker_instance

        worker = Worker(broker_instance=mock_broker, queues=["queue1"])
        worker._running = False

        # Mock sleep to immediately exit the loop
        def sleep_side_effect(seconds):
            worker._running = False

        mock_sleep.side_effect = sleep_side_effect

        worker.start()

        mock_broker.declare_queue.assert_called_with("queue1")
        mock_worker_class.assert_called_once()
        mock_worker_instance.start.assert_called_once()
        mock_worker_instance.stop.assert_called_once()
        mock_worker_instance.join.assert_called_once()

    @patch("src.dramatiq_job_starter.worker.dramatiq.Worker")
    @patch("src.dramatiq_job_starter.worker.time.sleep")
    def test_start_with_auto_queues(self, mock_sleep, mock_worker_class):
        """Test Worker.start with auto-declared queues."""
        mock_broker = MagicMock()
        mock_actor = MagicMock()
        mock_actor.queue_name = "test_queue"
        mock_broker.actors = {"actor1": mock_actor}
        mock_worker_instance = MagicMock()
        mock_worker_class.return_value = mock_worker_instance

        worker = Worker(broker_instance=mock_broker)
        worker._running = False

        def sleep_side_effect(seconds):
            worker._running = False

        mock_sleep.side_effect = sleep_side_effect

        worker.start()

        mock_broker.declare_queue.assert_called_with("test_queue")

    @patch("src.dramatiq_job_starter.worker.dramatiq.Worker")
    def test_start_empty_queues(self, mock_worker_class):
        """Test Worker.start with empty queues."""
        mock_broker = MagicMock()
        mock_broker.actors = {}

        worker = Worker(broker_instance=mock_broker, queues=[])

        worker.start()

        # Worker should not be created
        mock_worker_class.assert_not_called()

    @patch("src.dramatiq_job_starter.worker.dramatiq.Worker")
    @patch("src.dramatiq_job_starter.worker.time.sleep")
    @patch("src.dramatiq_job_starter.worker.threading.current_thread")
    def test_start_non_main_thread(self, mock_current_thread, mock_sleep, mock_worker_class):
        """Test Worker.start in non-main thread skips signal handler."""
        mock_broker = MagicMock()
        mock_broker.actors = {}
        mock_worker_instance = MagicMock()
        mock_worker_class.return_value = mock_worker_instance

        # Simulate non-main thread
        mock_thread = MagicMock()
        mock_main_thread = MagicMock()
        mock_current_thread.return_value = mock_thread

        worker = Worker(broker_instance=mock_broker, queues=["queue1"])
        worker._running = False

        def sleep_side_effect(seconds):
            worker._running = False

        mock_sleep.side_effect = sleep_side_effect

        # Patch main_thread to return a different thread
        with patch("src.dramatiq_job_starter.worker.threading.main_thread", return_value=mock_main_thread):
            worker.start()

        # Should still work, just skip signal handler registration
        mock_worker_class.assert_called_once()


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

    @patch("src.dramatiq_job_starter.worker.Worker")
    def test_run_worker_defaults(self, mock_worker_class):
        """Test run_worker with defaults."""
        mock_broker = MagicMock()
        mock_worker_instance = MagicMock()
        mock_worker_class.return_value = mock_worker_instance

        run_worker(mock_broker)

        mock_worker_class.assert_called_once_with(
            broker_instance=mock_broker,
            queues=None,
            worker_timeout=3600000,
            shutdown_timeout=60000,
        )
