"""
高性能并发跳表实现。
用于 MemTable 的底层数据结构，支持 MVCC 多版本数据。

优化策略：
  - 细粒度节点级锁：每个节点独立加锁，插入时只锁前驱节点
  - 乐观查找（无锁遍历）：搜索路径不持锁，只在修改时验证
  - 逻辑删除（标记清除）：延迟物理删除，减少锁竞争
  - 跳表高度随机化：p=0.5，期望 O(log n) 复杂度
  - 批量大小更新：减少 size 锁的竞争频率
"""

import random
import threading
from typing import Optional, List, Tuple, Any


class SkipNode:
    """跳表节点，存储 key-value 多版本数据"""

    __slots__ = ('key', 'versions', 'forward', 'lock', 'marked')

    def __init__(self, key: bytes, level: int):
        self.key = key
        # versions: (timestamp, value, is_delete) 列表，按 timestamp 降序
        self.versions: List[Tuple[int, Optional[bytes], bool]] = []
        self.forward: List[Optional['SkipNode']] = [None] * (level + 1)
        self.lock = threading.Lock()
        self.marked = False  # 逻辑删除标记

    def add_version(self, timestamp: int, value: Optional[bytes], is_delete: bool = False):
        """添加新版本（按 timestamp 降序插入，二分查找位置）"""
        entry = (timestamp, value, is_delete)
        if not self.versions:
            self.versions.append(entry)
            return
        # 二分查找插入位置（降序）
        lo, hi = 0, len(self.versions)
        while lo < hi:
            mid = (lo + hi) // 2
            if self.versions[mid][0] > timestamp:
                lo = mid + 1
            elif self.versions[mid][0] < timestamp:
                hi = mid
            else:
                self.versions[mid] = entry
                return
        self.versions.insert(lo, entry)

    def get_visible_version(self, read_ts: int) -> Tuple[Optional[bytes], bool]:
        """
        获取对 read_ts 可见的版本。
        返回 (value, is_deleted)
        规则：找到 <= read_ts 的最大 timestamp 版本
        """
        for ts, val, is_del in self.versions:
            if ts <= read_ts:
                return val, is_del
        return None, False  # 不可见

    def get_latest_commit_ts(self) -> int:
        """获取最新版本的提交时间戳"""
        if self.versions:
            return self.versions[0][0]
        return 0

    def get_latest_before(self, ts: int) -> int:
        """获取 ts 之前的最新提交时间戳"""
        for t, _, _ in self.versions:
            if t <= ts:
                return t
        return 0


class SkipList:
    """
    高性能并发跳表，支持 MVCC 多版本数据。
    
    并发控制策略：
    - 查找：无锁遍历（乐观读），不阻塞写操作
    - 插入：锁住新节点覆盖的所有层的前驱节点（从低层到高层，避免死锁）
    - 删除：逻辑删除（标记 marked=True），不阻塞读
    - 大小更新：批量模式，减少锁开销
    """

    MAX_LEVEL = 16
    P = 0.5

    def __init__(self):
        # 哨兵节点：head 是最小 key，tail 是最大 key
        self.head = SkipNode(b'', self.MAX_LEVEL)
        self.tail = SkipNode(b'\xff' * 256, self.MAX_LEVEL)
        for i in range(self.MAX_LEVEL + 1):
            self.head.forward[i] = self.tail
        self._size = 0
        self._size_lock = threading.Lock()  # 保护 _size
        self._size_pending = 0  # 待提交的大小变更
        self._size_batch = 32  # 批量大小

    def _random_level(self) -> int:
        """生成随机层级（几何分布，期望值 = 1/(1-p) = 2）"""
        level = 0
        while random.random() < self.P and level < self.MAX_LEVEL:
            level += 1
        return level

    def _find_preds(self, key: bytes) -> Tuple[List[SkipNode], List[SkipNode]]:
        """
        查找 key 的前驱节点和当前节点（用于插入/删除）。
        返回 (preds, succs)，preds[i].forward[i] == succs[i]
        遍历时跳过已标记节点。
        """
        preds = [None] * (self.MAX_LEVEL + 1)
        succs = [None] * (self.MAX_LEVEL + 1)
        curr = self.head

        for level in range(self.MAX_LEVEL, -1, -1):
            # 快速跳过已标记节点和小于目标 key 的节点
            while True:
                succ = curr.forward[level]
                while succ is not None and succ.marked and succ is not self.tail:
                    succ = succ.forward[level]
                if succ is None or succ is self.tail or succ.key >= key:
                    break
                curr = succ
            preds[level] = curr
            succs[level] = curr.forward[level]

        return preds, succs

    def search(self, key: bytes) -> Optional[SkipNode]:
        """搜索节点（无锁乐观读）"""
        curr = self.head
        for level in range(self.MAX_LEVEL, -1, -1):
            while True:
                nxt = curr.forward[level]
                if nxt is None or nxt is self.tail or nxt.key > key:
                    break
                if nxt.key == key:
                    return nxt if not nxt.marked else None
                curr = nxt
        return None

    def insert_version(self, key: bytes, timestamp: int,
                       value: Optional[bytes], is_delete: bool = False) -> bool:
        """
        插入或更新 key 的一个版本。
        若 key 已存在，追加版本到现有节点；否则创建新节点。
        返回 True 表示新节点创建（用于 MemTable 大小追踪）。
        """
        while True:
            preds, succs = self._find_preds(key)
            node = succs[0]

            if node is not None and node is not self.tail \
                    and node.key == key and not node.marked:
                # key 已存在，追加版本（快速路径——只锁该节点）
                with node.lock:
                    if node.marked:
                        continue  # 重试
                    node.add_version(timestamp, value, is_delete)
                    return False  # 没有创建新节点

            # 需要创建新节点
            level = self._random_level()
            new_node = SkipNode(key, level)
            new_node.add_version(timestamp, value, is_delete)

            # 锁住所有层的前驱节点（从低层到高层，避免死锁）
            locks_held = []
            try:
                for lvl in range(level + 1):
                    preds[lvl].lock.acquire()
                    locks_held.append(lvl)

                # 验证前驱仍然有效且后继未被标记
                valid = True
                for lvl in range(level + 1):
                    if preds[lvl].marked or preds[lvl].forward[lvl] != succs[lvl]:
                        valid = False
                        break
                    sl = succs[lvl]
                    if sl is not None and sl is not self.tail and sl.marked:
                        valid = False
                        break

                if not valid:
                    continue  # 重试

                # 插入新节点（更新所有层的指针）
                for lvl in range(level + 1):
                    new_node.forward[lvl] = succs[lvl]
                    preds[lvl].forward[lvl] = new_node

                self._incr_size()
                return True

            finally:
                for lvl in reversed(locks_held):
                    preds[lvl].lock.release()

    def _incr_size(self):
        """线程安全的大小递增（批量模式）"""
        with self._size_lock:
            self._size_pending += 1
            if self._size_pending >= self._size_batch:
                self._size += self._size_pending
                self._size_pending = 0

    def _flush_size(self):
        """强制刷新待提交的大小变更"""
        with self._size_lock:
            if self._size_pending > 0:
                self._size += self._size_pending
                self._size_pending = 0

    def get(self, key: bytes, read_ts: int) -> Tuple[Optional[bytes], bool]:
        """
        读取指定时间戳下可见的值。
        返回 (value, is_deleted)
        """
        node = self.search(key)
        if node is None:
            return None, False
        return node.get_visible_version(read_ts)

    def remove_logically(self, key: bytes) -> bool:
        """逻辑删除节点（标记为 marked）"""
        while True:
            preds, succs = self._find_preds(key)
            node = succs[0]
            if node is None or node is self.tail or node.key != key or node.marked:
                return False

            with node.lock:
                if node.marked:
                    return False
                node.marked = True
                # 不需要减少 size（逻辑删除保留节点用于 MVCC）
                return True

    def scan(self, start_key: bytes, end_key: bytes, read_ts: int):
        """
        范围扫描 [start_key, end_key)，返回迭代器。
        只返回对 read_ts 可见的已提交版本。
        使用无锁遍历。
        """
        # 找到起始位置（快速定位）
        curr = self.head
        for level in range(self.MAX_LEVEL, -1, -1):
            while True:
                nxt = curr.forward[level]
                if nxt is None or nxt is self.tail or nxt.key >= start_key:
                    break
                curr = nxt

        # 从第 0 层顺序遍历
        curr = curr.forward[0]
        while curr is not None and curr is not self.tail and curr.key < end_key:
            if not curr.marked:
                val, is_del = curr.get_visible_version(read_ts)
                if val is not None and not is_del:
                    yield curr.key, val
            curr = curr.forward[0]

    def get_all_entries(self) -> List[Tuple[bytes, List[Tuple[int, Optional[bytes], bool]]]]:
        """获取所有未标记节点的版本数据（用于刷写 SSTable）"""
        entries = []
        curr = self.head.forward[0]
        while curr is not self.tail and curr is not None:
            if not curr.marked and curr.versions:
                entries.append((curr.key, list(curr.versions)))
            curr = curr.forward[0]
        return entries

    @property
    def size(self) -> int:
        """获取精确大小（含待提交增量）"""
        self._flush_size()
        return self._size

    def __len__(self) -> int:
        return self.size
