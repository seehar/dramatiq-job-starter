import logging
import signal
import threading
import time

import dramatiq

logger = logging.getLogger(__name__)


class Worker:
    """
    Worker 启动器

    提供简化的 Worker 启动接口，支持自定义队列监听
    """

    def __init__(
        self,
        broker_instance: dramatiq.Broker,
        queues: list[str] | None = None,
        worker_timeout: int = 3600000,
        shutdown_timeout: int = 60000,
    ):
        """
        初始化 Worker

        :param broker_instance: Dramatiq Broker 实例
        :param queues: 要监听的队列列表，如果为 None 则自动声明所有 Actor 队列
        :param worker_timeout: Worker 超时时间（毫秒）
        :param shutdown_timeout: 关闭超时时间（毫秒）
        """
        self.broker = broker_instance
        self.queues = queues
        self.worker_timeout = worker_timeout
        self.shutdown_timeout = shutdown_timeout
        self._worker: dramatiq.Worker | None = None
        self._running = False

    def start(self) -> None:
        """
        启动 Worker（阻塞运行，直到收到终止信号）
        """
        # 声明队列
        if self.queues is None:
            # 自动声明所有 Actor 队列（去重）
            queues_to_listen = set()
            for _actor_name, actor in self.broker.actors.items():
                queue_name = actor.queue_name
                self.broker.declare_queue(queue_name)
                queues_to_listen.add(queue_name)
            queues_to_listen = list(queues_to_listen)
            logger.info(f"自动声明了 {len(queues_to_listen)} 个队列: {queues_to_listen}")
        else:
            # 声明指定的队列
            for queue in self.queues:
                self.broker.declare_queue(queue)
            queues_to_listen = self.queues

        if not queues_to_listen:
            logger.warning("没有可监听的队列，退出")
            return

        # 设置信号处理器（仅在主线程中）
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT, self._signal_handler)
            signal.signal(signal.SIGTERM, self._signal_handler)
        else:
            logger.warning("非主线程，跳过信号处理器注册")

        # 创建并启动 Worker
        self._worker = dramatiq.Worker(
            self.broker,
            queues=set(queues_to_listen),
            worker_timeout=self.worker_timeout,
        )

        logger.info(f"启动 Worker 监听队列: {queues_to_listen}")
        logger.info(f"已注册的 Actor: {list(self.broker.actors.keys())}")

        self._worker.start()
        self._running = True

        # 等待信号（使用 dramatiq CLI 的方式）
        while self._running:
            time.sleep(1)

        # 停止 Worker
        logger.info("正在停止 Worker...")
        self._worker.stop(timeout=self.shutdown_timeout)
        self._worker.join()
        logger.info("Worker 已停止")

    def stop(self) -> None:
        """
        停止 Worker
        """
        self._running = False

    def _signal_handler(self, signum: int, _frame) -> None:
        """
        信号处理器

        :param signum: 信号编号
        :param _frame: 栈帧
        """
        if self._running:
            logger.info(f"收到信号 {signum}，正在关闭...")
            self._running = False
        else:
            logger.warning("正在关闭中，忽略信号...")


def run_worker(
    broker_instance: dramatiq.Broker,
    queues: list[str] | None = None,
    worker_timeout: int = 3600000,
    shutdown_timeout: int = 60000,
) -> None:
    """
    快捷启动 Worker 函数

    :param broker_instance: Dramatiq Broker 实例
    :param queues: 要监听的队列列表，如果为 None 则自动声明所有 Actor 队列
    :param worker_timeout: Worker 超时时间（毫秒）
    :param shutdown_timeout: 关闭超时时间（毫秒）
    """
    worker = Worker(
        broker_instance=broker_instance,
        queues=queues,
        worker_timeout=worker_timeout,
        shutdown_timeout=shutdown_timeout,
    )
    worker.start()
