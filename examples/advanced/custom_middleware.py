"""
Advanced Example Custom Middleware
===================================

自定义中间件示例
"""

import logging
from typing import Any

import dramatiq
from dramatiq.middleware import Middleware

logger = logging.getLogger(__name__)


class CustomLoggingMiddleware(Middleware):
    """
    自定义日志中间件示例

    记录每个任务的执行情况
    """

    def before_process_message(self, broker: dramatiq.Broker, message: dramatiq.Message) -> None:
        """
        任务执行前回调

        :param broker: Dramatiq Broker
        :type broker: dramatiq.Broker
        :param message: 任务消息
        :type message: dramatiq.Message
        """
        logger.info(f"[Custom] Starting task: {message.actor_name} with message_id: {message.message_id}")

    def after_process_message(
        self,
        broker: dramatiq.Broker,
        message: dramatiq.MessageProxy,
        *,
        result: Any | None = None,
        exception: BaseException | None = None,
    ) -> None:
        """
        任务执行后回调

        :param broker: Dramatiq Broker
        :type broker: dramatiq.Broker
        :param message: 任务消息
        :type message: dramatiq.MessageProxy
        :param result: 执行结果
        :type result: Any | None
        :param exception: 异常信息
        :type exception: BaseException | None
        """
        if exception:
            logger.error(f"[Custom] Task failed: {message.actor_name} - {exception}")
        else:
            logger.info(f"[Custom] Task completed: {message.actor_name}")


class RetryWithBackoffMiddleware(Middleware):
    """
    自定义重试中间件示例

    在失败时记录重试次数
    """

    def before_process_message(self, broker: dramatiq.Broker, message: dramatiq.Message) -> None:
        """
        任务执行前回调

        :param broker: Dramatiq Broker
        :type broker: dramatiq.Broker
        :param message: 任务消息
        :type message: dramatiq.Message
        """
        retry_count = message.options.get("retries", 0)
        if retry_count > 0:
            logger.warning(f"[Retry] Task {message.actor_name} retry attempt {retry_count}")
