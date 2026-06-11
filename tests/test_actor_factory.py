"""Tests for actor_factory module."""

from unittest.mock import MagicMock, patch

import dramatiq

from src.dramatiq_job_starter.actor.actor_factory import ActorFactory, job


class TestActorFactory:
    """Tests for ActorFactory class."""

    def test_actor_decorator(self):
        """Test ActorFactory.actor decorator."""

        @ActorFactory.actor(queue_name="test", actor_name="test_actor")
        def test_task(x: int) -> int:
            return x * 2

        assert callable(test_task)
        assert hasattr(test_task, "actor_name")

    def test_job_alias(self):
        """Test that job is an alias for ActorFactory."""
        assert job is ActorFactory

    @patch("src.dramatiq_job_starter.actor.actor_factory.dramatiq.get_broker")
    def test_send(self, mock_get_broker):
        """Test ActorFactory.send method."""
        mock_broker = MagicMock()
        mock_actor = MagicMock()
        mock_broker.get_actor.return_value = mock_actor
        mock_get_broker.return_value = mock_broker

        ActorFactory.send("test_actor", "arg1", "arg2")

        mock_broker.get_actor.assert_called_once_with("test_actor")
        mock_actor.send.assert_called_once_with("arg1", "arg2")

    @patch("src.dramatiq_job_starter.actor.actor_factory.dramatiq.get_broker")
    def test_send_with_options_delay(self, mock_get_broker):
        """Test ActorFactory.send_with_options with delay."""
        mock_broker = MagicMock()
        mock_actor = MagicMock()
        mock_broker.get_actor.return_value = mock_actor
        mock_get_broker.return_value = mock_broker

        ActorFactory.send_with_options("test_actor", "arg1", delay=5000)

        mock_actor.send_with_options.assert_called_once_with(
            args=("arg1",), kwargs={}, delay=5000
        )

    @patch("src.dramatiq_job_starter.actor.actor_factory.dramatiq.get_broker")
    def test_send_with_options_no_delay(self, mock_get_broker):
        """Test ActorFactory.send_with_options without delay."""
        mock_broker = MagicMock()
        mock_actor = MagicMock()
        mock_broker.get_actor.return_value = mock_actor
        mock_get_broker.return_value = mock_broker

        ActorFactory.send_with_options("test_actor", "arg1")

        mock_actor.send.assert_called_once_with("arg1")
