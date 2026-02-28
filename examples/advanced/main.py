"""
Advanced Example Main
高级使用示例 - 自定义配置和中间件
"""

from examples.advanced.custom_middleware import CustomLoggingMiddleware
from src.dramatiq_job_starter import (
    Worker,
    dramatiq_job,
    init_broker,
    setup_logging,
)

# 配置日志
setup_logging()


if __name__ == "__main__":
    print("Starting Advanced Worker...")

    # 自定义 Broker 配置（必须在定义 Actor 之前）
    custom_broker = init_broker(
        redis_host="localhost",
        redis_port=6379,
        redis_db=0,
        redis_db_result=1,
        namespace="dramatiq-advanced",
        heartbeat_interval=15,
        worker_ttl=60,
        custom_middleware=[CustomLoggingMiddleware()],
    )

    # 定义自定义配置的 Actor（必须在 init_broker 之后）
    @dramatiq_job.actor(
        queue_name="advanced",
        max_retries=3,
        min_backoff=2000,
        max_backoff=30000,
    )
    def heavy_task(data: dict) -> dict:
        """
        重量级任务（带重试配置）

        Args:
            data: 输入数据

        Returns:
            处理后的数据
        """
        import time

        # 模拟耗时操作
        time.sleep(2)

        # 随机失败（用于测试重试）
        import random

        if random.random() < 0.2:
            raise ValueError("Random failure for testing retries")

        return {"processed": True, "data": data}

    print("Broker initialized with custom namespace: dramatiq-advanced")
    print(f"Registered actors: {list(custom_broker.actors.keys())}")

    # 创建 Worker
    worker = Worker(
        broker_instance=custom_broker,
        queues=["advanced"],
    )

    # 启动 Worker
    worker.start()
