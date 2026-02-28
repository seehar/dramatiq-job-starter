"""
Simple Example Actors
====================

简单的 Actor 定义示例
"""

import logging

from src.dramatiq_job_starter import dramatiq_job

logger = logging.getLogger(__name__)


@dramatiq_job.actor(
    queue_name="hello",
    store_results=True,
    on_success="success_handle",
    on_failure="failure_handle",
)
def hello_task(name: str) -> str:
    """
    简单的问候任务

    :param name: 名称
    :type name: str
    :return: 问候消息
    :rtype: str
    """
    logger.info(f"[HelloWorker] Hello task: {name}")
    return f"Hello, {name}!"


@dramatiq_job.actor(
    queue_name="hello",
    store_results=True,
    on_success="success_handle",
    on_failure="failure_handle",
)
def hello_error_task():
    """
    错误任务

    :return:
    """
    logger.info("[HelloWorker] Hello error task")
    return 1 / 0
