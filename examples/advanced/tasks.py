"""
Advanced Example Tasks
高级任务发送示例 - 查询结果
"""

import json
import time

from redis import Redis

from src.dramatiq_job_starter import dramatiq_job, init_broker

# 初始化 Broker（使用与 Worker 相同的配置）
broker = init_broker(
    redis_host="localhost",
    redis_port=6379,
    redis_db=0,
    redis_db_result=1,
    redis_password="123456",
    namespace="dramatiq-advanced",
)

# 创建 Redis 客户端（连接到结果数据库）
redis_client = Redis(
    host="localhost",
    port=6379,
    db=1,
    password="123456",
    decode_responses=False,
)

if __name__ == "__main__":
    # 发送任务并获取消息
    message = dramatiq_job.send("heavy_task", {"task_id": "12345", "value": "advanced_data"})
    print(f"Sent task with message_id: {message.message_id}")

    # 等待任务完成
    print("Waiting for task completion...")
    time.sleep(5)

    # 查询结果
    result_key = f"dramatiq-advanced:advanced:heavy_task:{message.message_id}"
    stored_result = redis_client.lrange(result_key, 0, -1)

    if stored_result:
        result_data = json.loads(stored_result[0])
        print(f"Task result: {result_data}")

        # 查看时间信息
        if "_timing" in result_data:
            timing = result_data["_timing"]
            print(f"Execution time: {timing['duration_ms']}ms")
            print(f"Worker ID: {timing['worker_id']}")
    else:
        print("No result found (task may still be processing or failed)")
