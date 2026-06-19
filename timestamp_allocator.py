"""
全局时间戳分配器。
使用单调递增的整数作为系统时间戳。
线程安全。
"""

import threading
import time


class TimestampAllocator:
    """
    全局单调递增时间戳分配器。
    每调用一次 allocate() 返回一个更大的时间戳。
    commit_ts 必须 > read_ts。
    """

    def __init__(self, initial: int = 1):
        self._ts = initial
        self._lock = threading.Lock()

    def allocate(self) -> int:
        """分配一个时间戳"""
        with self._lock:
            self._ts += 1
            return self._ts

    def current(self) -> int:
        """获取当前最大时间戳（不递增）"""
        with self._lock:
            return self._ts

    def set_at_least(self, ts: int):
        """确保时间戳至少为 ts（用于崩溃恢复）"""
        with self._lock:
            if ts > self._ts:
                self._ts = ts
