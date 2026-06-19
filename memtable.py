"""
MemTable 内存表模块。
基于跳表的 MVCC 内存存储。
支持双缓冲：当前活跃 MemTable + 不可变 Immutable MemTable，
刷写过程中写请求切换到新的 MemTable，不阻塞。
"""

import threading
from typing import Optional, List, Tuple, Iterator
from skiplist import SkipList


class MemTable:
    """
    基于 SkipList 的 MemTable。
    每个 Key 维护多个时间戳版本。
    """

    def __init__(self, max_size: int = 64 * 1024 * 1024):
        self._skiplist = SkipList()
        self._max_size = max_size  # 最大字节数（近似）
        self._approx_size = 0
        self._lock = threading.Lock()
        self._is_immutable = False
        self._id = id(self)  # 唯一标识

    @property
    def id(self):
        return self._id

    def put(self, key: bytes, value: Optional[bytes], timestamp: int, is_delete: bool = False):
        """写入一个版本"""
        is_new = self._skiplist.insert_version(key, timestamp, value, is_delete)
        with self._lock:
            if is_new:
                self._approx_size += len(key) + (len(value) if value else 0) + 64  # 估算开销
            else:
                self._approx_size += (len(value) if value else 0)

    def get(self, key: bytes, read_ts: int) -> Tuple[Optional[bytes], bool]:
        """读取可见版本"""
        return self._skiplist.get(key, read_ts)

    def scan(self, start_key: bytes, end_key: bytes, read_ts: int):
        """范围扫描"""
        yield from self._skiplist.scan(start_key, end_key, read_ts)

    def get_all_entries(self):
        """获取所有数据（用于刷写 SSTable）"""
        return self._skiplist.get_all_entries()

    def mark_immutable(self):
        """标记为不可变（准备刷写到磁盘）"""
        self._is_immutable = True

    @property
    def is_immutable(self) -> bool:
        return self._is_immutable

    @property
    def should_flush(self) -> bool:
        """判断是否应该刷写"""
        with self._lock:
            return self._approx_size >= self._max_size

    @property
    def size(self) -> int:
        with self._lock:
            return self._approx_size

    @property
    def key_count(self) -> int:
        return len(self._skiplist)

    def __len__(self) -> int:
        return self.key_count
