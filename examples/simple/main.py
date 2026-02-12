"""
Simple Example Main
简单使用示例 - 启动 Worker

使用方式：
1. CLI 模式: uv run dramatiq examples.simple.main -p 2 -t 10 -Q hello
2. 直接运行: uv run python examples/simple/main.py
"""

# 导入 actors 以注册到 broker
from examples.simple.actors import hello_task
from examples.simple.callbacks import failure_handle, success_handle  # noqa: F401
from src.dramatiq_worker_starter import init_broker, run_worker
from src.dramatiq_worker_starter.utils import setup_logging

# 配置日志
setup_logging()
broker = init_broker(
    redis_host="localhost",
    redis_port=6379,
    redis_db=0,
    redis_db_result=1,
    redis_password="123456",
)

# 显式声明队列（CLI 模式也需要）
broker.declare_queue("hello")

# 当直接运行此脚本时（非 dramatiq CLI），才调用 run_worker
# dramatiq CLI 会自己启动 worker
if __name__ == "__main__":
    print("Starting Worker (direct mode)...")
    print(f"Registered actors: {hello_task.actor_name}")
    run_worker(broker, queues=["hello"])
