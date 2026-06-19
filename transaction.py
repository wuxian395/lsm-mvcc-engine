"""
事务模块。
实现快照隔离（Snapshot Isolation）+ 乐观并发控制（OCC）。
冲突检测：first-commit-wins 策略。
支持事务超时：长时间未提交的事务会被自动中止，防止阻塞 GC。
"""

import threading
import time
from typing import Optional, Iterator, Tuple, TYPE_CHECKING

if TYPE_CHECKING:
    from engine import Engine


class Transaction:
    """
    快照隔离事务。
    - read_ts: 事务开始时的系统时间戳（快照点）
    - commit_ts: 提交时分配的时间戳
    - read_set: 读过的 key 集合（用于冲突检测）
    - write_set: 写过的 key 及对应值字典
    - created_at: 事务创建时间（用于超时检测）
    """

    STATUS_ACTIVE = 0
    STATUS_COMMITTED = 1
    STATUS_ABORTED = 2
    STATUS_TIMED_OUT = 3  # 超时中止

    def __init__(self, engine: 'Engine', txn_id: int, read_ts: int):
        self.engine = engine
        self.txn_id = txn_id
        self.read_ts = read_ts  # 快照时间戳
        self.commit_ts = 0  # 提交时分配
        self.read_set: set = set()  # 读过的 key
        self.write_set: dict = {}  # key -> (value, 是否删除)
        self.status = self.STATUS_ACTIVE
        self._lock = threading.Lock()
        self.created_at = time.time()  # 创建时间，用于超时检测

    def get(self, key: bytes) -> Optional[bytes]:
        """读取 key 在当前快照下的值"""
        if self.status != self.STATUS_ACTIVE:
            raise RuntimeError("Transaction is not active")

        key = key if isinstance(key, bytes) else key.encode()

        # 先查本事务的写集合
        with self._lock:
            if key in self.write_set:
                val, is_del = self.write_set[key]
                return None if is_del else val

        # 记录到读集合（用于冲突检测）
        self.read_set.add(key)

        # 查询引擎（先 MemTable -> Immutable -> SSTable）
        value = self.engine._read(key, self.read_ts)
        return value

    def put(self, key, value):
        """写入数据（暂存到写集合，提交时才持久化）"""
        if self.status != self.STATUS_ACTIVE:
            raise RuntimeError("Transaction is not active")

        key = key if isinstance(key, bytes) else key.encode()
        value = value if isinstance(value, bytes) else value.encode('utf-8') if isinstance(value, str) else bytes(value)

        with self._lock:
            self.write_set[key] = (value, False)

    def delete(self, key):
        """删除数据（标记为删除，提交时才生效）"""
        if self.status != self.STATUS_ACTIVE:
            raise RuntimeError("Transaction is not active")

        key = key if isinstance(key, bytes) else key.encode()

        with self._lock:
            self.write_set[key] = (None, True)

    def scan(self, start, end) -> Iterator[Tuple[bytes, bytes]]:
        """范围扫描（在当前快照下）"""
        if self.status != self.STATUS_ACTIVE:
            raise RuntimeError("Transaction is not active")

        start = start if isinstance(start, bytes) else start.encode()
        end = end if isinstance(end, bytes) else end.encode()

        # 从引擎获取范围扫描结果
        for key, value in self.engine._scan(start, end, self.read_ts):
            with self._lock:
                if key in self.write_set:
                    val, is_del = self.write_set[key]
                    if is_del:
                        continue
                    yield key, val
                else:
                    self.read_set.add(key)
                    yield key, value

        # 输出写集合中在范围内的新 key，并加入 read_set 用于冲突检测
        with self._lock:
            for key, (val, is_del) in self.write_set.items():
                if start <= key < end and key not in self.read_set:
                    self.read_set.add(key)  # 关键修复：扫描输出的 key 必须加入读集合
                    if not is_del:
                        yield key, val

    def commit(self) -> bool:
        """
        提交事务。
        1. 分配 commit_ts
        2. 冲突检测：检查 read_set 中的 key 是否在 [read_ts+1, commit_ts] 被修改
        3. 写入 WAL
        4. 应用变更到 MemTable
        5. fsync WAL
        返回 True 表示成功，False 表示冲突（已回滚）
        """
        if self.status != self.STATUS_ACTIVE:
            return False

        return self.engine._commit_txn(self)

    def rollback(self):
        """回滚事务，放弃所有变更"""
        if self.status != self.STATUS_ACTIVE:
            return
        self.engine._rollback_txn(self)

    def mark_committed(self, commit_ts: int):
        self.status = self.STATUS_COMMITTED
        self.commit_ts = commit_ts

    def mark_aborted(self):
        self.status = self.STATUS_ABORTED

    def mark_timed_out(self):
        """标记为超时中止"""
        self.status = self.STATUS_TIMED_OUT

    def is_active(self) -> bool:
        return self.status == self.STATUS_ACTIVE

    def age_seconds(self) -> float:
        """返回事务已存活秒数（用于超时检测）"""
        return time.time() - self.created_at
