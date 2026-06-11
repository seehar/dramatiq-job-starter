"""Tests for util/logger module."""

import logging

from src.dramatiq_job_starter.util.logger import get_logger, setup_logging


class TestSetupLogging:
    """Tests for setup_logging function."""

    def test_setup_logging_default(self):
        """Test setup_logging with default parameters."""
        # Should not raise
        setup_logging()

    def test_setup_logging_custom_level(self):
        """Test setup_logging with custom level."""
        setup_logging(level=logging.DEBUG)
        # Should not raise

    def test_setup_logging_custom_format(self):
        """Test setup_logging with custom format."""
        setup_logging(format_string="%(message)s")
        # Should not raise

    def test_setup_logging_custom_date_format(self):
        """Test setup_logging with custom date format."""
        setup_logging(date_format="%H:%M:%S")
        # Should not raise

    def test_setup_logging_all_params(self):
        """Test setup_logging with all parameters."""
        setup_logging(
            level=logging.WARNING,
            format_string="%(levelname)s: %(message)s",
            date_format="%Y/%m/%d",
        )
        # Should not raise


class TestGetLogger:
    """Tests for get_logger function."""

    def test_get_logger(self):
        """Test get_logger returns a Logger instance."""
        logger = get_logger("test_module")
        assert isinstance(logger, logging.Logger)
        assert logger.name == "test_module"

    def test_get_logger_different_names(self):
        """Test get_logger with different names."""
        logger1 = get_logger("module1")
        logger2 = get_logger("module2")
        assert logger1.name == "module1"
        assert logger2.name == "module2"
        assert logger1 is not logger2

    def test_get_logger_same_name(self):
        """Test get_logger with same name returns same instance."""
        logger1 = get_logger("same_module")
        logger2 = get_logger("same_module")
        assert logger1 is logger2
