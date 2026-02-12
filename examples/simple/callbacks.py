"""
Callback Actors
===============

回调 Actor 定义 - 用于接收外部 Worker 的任务完成回调
实际处理逻辑由爬虫中台的 Docker Worker 执行
"""

import dramatiq

# 这些 actor 只作为占位符注册到 broker
# 实际执行由爬虫中台的 success_handle / failure_handle 完成


@dramatiq.actor(queue_name="other")
def success_handle(message: dict, _result):
    """成功回调 - 实际处理在爬虫中台"""
    pass


@dramatiq.actor(queue_name="other")
def failure_handle(message: dict, exception_info: dict):
    """失败回调 - 实际处理在爬虫中台"""
    pass
