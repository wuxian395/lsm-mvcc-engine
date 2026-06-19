"""
LSM-Tree MVCC 事务型存储引擎主模块。
整合：WAL、MemTable（双缓冲）、SSTable 层级、Compaction 后台合并、事务管理。
支持组提交（Group Commit）以提升高并发写入吞吐。

API:
  - begin() -> Transaction
  - compact(level=0) -> 手动触发合并
  - acquire_snapshot() -> 轻量快照句柄

内部流程：
  写入: WAL → MemTable → (flush) Immutable → SSTable
  读取: MemTable → Immutable → SSTables (level 0 → N)
  组提交: 多事务批量 fsync，减少 I/O 次数

后续可探索的方向：
  - 分布式复制：基于 Raft 或 Paxos 实现多节点容错，将单机引擎升级为分布式 KV。
  - C++ 扩展或 asyncio 接口：提升吞吐或支持异步编程模型。
"""

import os
import struct
import threading
import time
import logging
from typing import Optional, Iterator, Tuple, Dict, Set, List
from dataclasses import dataclass, field

from skiplist import SkipList
from bloom_filter import BloomFilter
from timestamp_allocator import TimestampAllocator
from wal import WALWriter, WALReader, WALRecord, WAL_PUT, WAL_DELETE, WAL_COMMIT, WAL_ROLLBACK, WAL_BEGIN
from memtable import MemTable
from sstable import SSTable, SSTABLE_HEADER_SIZE
from transaction import Transaction
from compaction import CompactionManager, MAX_LEVEL

# 配置日志
logger = logging.getLogger("LSMEngine")


# ============================================================
# 组提交管理器
# ============================================================

@dataclass
class PendingCommit:
    """等待组提交的事务信息"""
    txn: Transaction
    commit_ts: int
    ready_event: threading.Event = field(default_factory=threading.Event)
    success: bool = False  # 组提交是否成功（fsync + apply 均通过）


class GroupCommitManager:
    """
    组提交管理器。
    多个事务的 WAL 写入合并为一次 fsync，显著提升高并发写入吞吐。
    
    工作流程：
      1. 事务完成冲突检测后，将 WAL 记录写入缓冲区
      2. 注册到 group_commit 队列
      3. 后台 fsync 线程定期（或达到阈值时）执行一次 fsync
      4. fsync 完成后，同时唤醒所有等待的事务
    """

    def __init__(self, engine: 'Engine', interval_ms: float = 2.0, max_batch: int = 32):
        self.engine = engine
        self.interval = interval_ms / 1000.0  # 转换为秒
        self.max_batch = max_batch
        self._pending: List[PendingCommit] = []
        self._lock = threading.Lock()
        self._cv = threading.Condition(self._lock)
        self._running = False
        self._thread: Optional[threading.Thread] = None
        # 统计
        self.total_syncs = 0
        self.total_commits = 0

    def start(self):
        """启动组提交后台线程"""
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._sync_loop, daemon=True,
                                        name="group-commit-worker")
        self._thread.start()

    def stop(self):
        """停止组提交后台线程"""
        self._running = False
        with self._cv:
            self._cv.notify_all()
        if self._thread:
            self._thread.join(timeout=5)

    def submit(self, txn: Transaction, commit_ts: int) -> bool:
        """
        提交事务到组提交队列。
        冲突检测应在调用此方法前完成。
        返回 True 表示提交成功（fsync + apply 均通过），False 表示失败或超时。
        """
        pending = PendingCommit(txn=txn, commit_ts=commit_ts)

        with self._lock:
            self._pending.append(pending)
            self.total_commits += 1
            # 达到批次大小时立即唤醒 sync 线程
            if len(self._pending) >= self.max_batch:
                self._cv.notify()

        # 等待组提交完成（最多等 10 秒）
        if pending.ready_event.wait(timeout=10.0):
            # 必须检查 success 字段：fsync 失败时 ready_event 也会被设置
            # 但 success=False，表示事务实际已回滚
            return pending.success
        # 超时：事务未在时限内处理
        pending.success = False
        return False

    def _sync_loop(self):
        """后台同步循环：定期 fsync WAL，唤醒等待事务"""
        while self._running:
            with self._lock:
                # 等待有事务或超时
                self._cv.wait(timeout=self.interval)

                if not self._pending:
                    continue

                # 取出当前批次
                batch = list(self._pending)
                self._pending.clear()

            # 执行一次 fsync（在锁外执行，避免阻塞新提交）
            fsync_ok = False
            try:
                self.engine._wal_writer.sync()
                self.total_syncs += 1
                fsync_ok = True
            except Exception as e:
                # fsync 失败 → 标记批次中所有事务为回滚
                # 不设置 ready_event，让 submit() 超时返回 False
                for p in batch:
                    p.txn.mark_aborted()
                    with self.engine._txn_lock:
                        self.engine._active_txns.pop(p.txn.txn_id, None)
                        self.engine._invalidate_min_read_ts()
                # 设置事件让调用方退出等待（调用方通过超时判断失败）
                for p in batch:
                    p.ready_event.set()
                continue

            # fsync 成功后：对所有事务应用到 MemTable 并通知完成
            if fsync_ok:
                for p in batch:
                    try:
                        self.engine._apply_to_memtable(p.txn.write_set, p.commit_ts)
                        with self.engine._commit_ts_lock:
                            for key in p.txn.write_set:
                                self.engine._last_commit_ts[key] = p.commit_ts
                        p.txn.mark_committed(p.commit_ts)
                        with self.engine._txn_lock:
                            self.engine._active_txns.pop(p.txn.txn_id, None)
                            self.engine._invalidate_min_read_ts()
                        p.success = True  # 标记为成功
                        p.ready_event.set()
                    except Exception:
                        # 单个事务应用失败 → 标记该事务为回滚
                        p.txn.mark_aborted()
                        with self.engine._txn_lock:
                            self.engine._active_txns.pop(p.txn.txn_id, None)
                            self.engine._invalidate_min_read_ts()
                        # success 保持 False，submit() 将返回 False
                        p.ready_event.set()

    @property
    def avg_batch_size(self) -> float:
        """平均批次大小"""
        if self.total_syncs == 0:
            return 0.0
        return self.total_commits / self.total_syncs


# ============================================================
# 主引擎
# ============================================================

class Engine:
    """
    支持 MVCC + 快照隔离的 LSM-Tree 事务型存储引擎。
    线程安全，支持多线程并发事务。
    可选启用组提交以提升写入吞吐。
    """

    def __init__(self, data_dir: str = "./lsm_data", enable_group_commit: bool = False,
                 txn_timeout: float = 600.0):
        """
        初始化存储引擎。
        - data_dir: 数据目录
        - enable_group_commit: 是否启用组提交
        - txn_timeout: 事务超时秒数（默认 600 秒 = 10 分钟），超时事务会被自动中止
        """
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.txn_timeout = txn_timeout

        # 时间戳分配器
        self._ts_allocator = TimestampAllocator()

        # WAL
        wal_path = os.path.join(data_dir, "wal.log")
        self._wal_writer = WALWriter(wal_path)
        self._wal_writer.open()

        # MemTable 双缓冲
        self._active_memtable = MemTable(max_size=64 * 1024 * 1024)  # 64MB
        self._immutable_memtable: Optional[MemTable] = None
        self._memtable_lock = threading.RLock()  # 可重入锁

        # Compaction 管理器
        self._compaction_mgr = CompactionManager(self, data_dir)

        # 组提交管理器
        self._enable_group_commit = enable_group_commit
        self._group_commit_mgr: Optional[GroupCommitManager] = None
        if enable_group_commit:
            self._group_commit_mgr = GroupCommitManager(self, interval_ms=2.0, max_batch=32)

        # 事务管理
        self._active_txns: Dict[int, Transaction] = {}  # 事务ID -> 事务对象
        self._txn_id_counter = 0
        self._txn_lock = threading.Lock()
        self._min_read_ts_cache: int = 0  # min_snapshot_ts 缓存
        self._min_read_ts_dirty: bool = True  # 缓存失效标记

        # 轻量级快照句柄（用于长时只读场景：分析、备份等）
        self._snapshot_handles: Dict[int, int] = {}  # handle_id -> timestamp
        self._snapshot_counter: int = 0

        # 已提交键的时间戳追踪（用于冲突检测）
        # last_commit_ts[key] = 最新提交时间戳
        self._last_commit_ts: Dict[bytes, int] = {}
        self._commit_ts_lock = threading.Lock()

        # 后台刷写线程
        self._flush_thread: Optional[threading.Thread] = None
        self._flush_running = False
        self._flush_cv = threading.Condition()

        # 恢复标志
        self._recovered = False

    def _start_background_tasks(self):
        """启动后台任务"""
        # 启动 Compaction
        self._compaction_mgr.start()
        # 启动组提交
        if self._group_commit_mgr:
            self._group_commit_mgr.start()
        # 启动刷写线程
        self._flush_running = True
        self._flush_thread = threading.Thread(target=self._flush_loop, daemon=True,
                                              name="flush-worker")
        self._flush_thread.start()

    def _stop_background_tasks(self):
        """停止后台任务"""
        self._flush_running = False
        with self._flush_cv:
            self._flush_cv.notify_all()
        if self._flush_thread:
            self._flush_thread.join(timeout=5)
        if self._group_commit_mgr:
            self._group_commit_mgr.stop()
        self._compaction_mgr.stop()

    def begin(self, snapshot: Optional[int] = None) -> Transaction:
        """
        开始一个新事务。
        - snapshot: 可指定快照时间戳（用于只读事务），None 则使用当前最大时间戳
        """
        # 确保已恢复
        if not self._recovered:
            self._recover()

        read_ts = snapshot if snapshot is not None else self._ts_allocator.current()

        with self._txn_lock:
            txn_id = self._txn_id_counter
            self._txn_id_counter += 1

        txn = Transaction(self, txn_id, read_ts)

        with self._txn_lock:
            self._active_txns[txn_id] = txn
            self._invalidate_min_read_ts()

        # 写入 BEGIN 记录到 WAL
        begin_rec = WALRecord(WAL_BEGIN, txn_id, read_ts)
        self._wal_writer.append(begin_rec)

        return txn

    def acquire_snapshot(self) -> int:
        """
        获取轻量级快照句柄，用于长时只读场景（分析、备份等）。
        返回句柄 ID，需通过 release_snapshot() 释放。
        
        与 begin() 事务不同：
        - 不需要 WAL 记录
        - 不需要冲突检测
        - 不参与事务生命周期管理
        - 仅用于保护 Compaction GC：持有快照期间，GC 不会删除该快照可见的旧版本
        """
        ts = self._ts_allocator.current()
        with self._txn_lock:
            handle = self._snapshot_counter
            self._snapshot_counter += 1
            self._snapshot_handles[handle] = ts
            self._invalidate_min_read_ts()
        return handle

    def release_snapshot(self, handle: int):
        """
        释放快照句柄。
        释放后，该句柄不再保护 Compaction GC，旧版本可被回收。
        """
        with self._txn_lock:
            if handle in self._snapshot_handles:
                del self._snapshot_handles[handle]
                self._invalidate_min_read_ts()

    def _commit_txn(self, txn: Transaction) -> bool:
        """
        事务提交内部逻辑。
        1. 分配 commit_ts
        2. OCC 冲突检测
        3. 写 WAL 数据记录
        4. 组提交模式：加入组提交队列，等待批量 fsync
           直接模式：单独 fsync → 应用 MemTable
        5. 返回结果
        """
        if not txn.is_active():
            return False

        commit_ts = self._ts_allocator.allocate()

        # OCC 冲突检测：检查 read_set 中的 key
        if not self._check_conflict(txn, commit_ts):
            self._rollback_txn(txn)
            return False

        # 写入 WAL：先写数据记录，再写 commit 记录
        for key, (value, is_delete) in txn.write_set.items():
            rec_type = WAL_DELETE if is_delete else WAL_PUT
            rec = WALRecord(rec_type, txn.txn_id, commit_ts,
                           key=key, value=value if value else b'',
                           is_delete=is_delete)
            self._wal_writer.append(rec)

        # 写 commit 记录
        commit_rec = WALRecord(WAL_COMMIT, txn.txn_id, commit_ts)
        self._wal_writer.append(commit_rec)

        # 组提交流程：加入队列，等待批量 fsync
        if self._group_commit_mgr:
            return self._group_commit_mgr.submit(txn, commit_ts)

        # 直接提交模式：单独 fsync + 应用 MemTable
        return self._direct_commit(txn, commit_ts)

    def _direct_commit(self, txn: Transaction, commit_ts: int) -> bool:
        """直接提交（非组提交模式）：fsync WAL + 应用 MemTable"""
        # fsync WAL（确保持久化）
        try:
            self._wal_writer.sync()
        except Exception:
            self._rollback_txn(txn)
            return False

        # 应用到 MemTable
        self._apply_to_memtable(txn.write_set, commit_ts)

        # 更新提交时间戳追踪
        with self._commit_ts_lock:
            for key in txn.write_set:
                self._last_commit_ts[key] = commit_ts

        # 标记事务已提交
        txn.mark_committed(commit_ts)

        # 从活跃事务列表移除
        with self._txn_lock:
            self._active_txns.pop(txn.txn_id, None)
            self._invalidate_min_read_ts()

        return True

    def _rollback_txn(self, txn: Transaction):
        """事务回滚"""
        if not txn.is_active():
            return

        # 写 rollback 记录到 WAL
        rollback_rec = WALRecord(WAL_ROLLBACK, txn.txn_id, 0)
        self._wal_writer.append(rollback_rec)
        self._wal_writer.sync()

        txn.mark_aborted()

        with self._txn_lock:
            self._active_txns.pop(txn.txn_id, None)
            self._invalidate_min_read_ts()

    def _abort_expired_txns(self):
        """
        自动中止超时事务。
        长事务会持有老快照时间戳，阻塞 GC 回收旧版本，
        因此超过 txn_timeout 的事务会被强制回滚。
        """
        now = time.time()
        with self._txn_lock:
            expired = [
                tid for tid, txn in self._active_txns.items()
                if txn.is_active() and now - txn.created_at > self.txn_timeout
            ]
        for tid in expired:
            with self._txn_lock:
                txn = self._active_txns.get(tid)
                if txn and txn.is_active():
                    logger.warning(
                        f"事务超时中止: txn_id={tid}, read_ts={txn.read_ts}, "
                        f"age={txn.age_seconds():.0f}s, timeout={self.txn_timeout}s")
                    txn.mark_timed_out()
                    self._active_txns.pop(tid, None)
                    self._invalidate_min_read_ts()

    def _invalidate_min_read_ts(self):
        """标记 min_read_ts 缓存失效（事务列表变更时调用）"""
        self._min_read_ts_dirty = True

    def _min_snapshot_ts(self) -> int:
        """
        返回当前所有活跃事务 + 快照句柄中的最小 read_ts（惰性缓存）。
        用于 GC：Compaction 时可安全丢弃 timestamp < min_read_ts 的旧版本。
        调用前先清理超时事务，防止长事务阻塞 GC。

        时间复杂度：需遍历 _active_txns 和 _snapshot_handles，
        若快照句柄较多，可能成为瓶颈。
        但快照句柄通常少数，且已使用缓存（_min_read_ts_dirty），性能可接受。
        """
        self._abort_expired_txns()
        with self._txn_lock:
            if self._min_read_ts_dirty:
                # 收集所有需要保护的时间戳
                ts_list = [txn.read_ts for txn in self._active_txns.values()]
                ts_list.extend(self._snapshot_handles.values())
                if not ts_list:
                    self._min_read_ts_cache = self._ts_allocator.current()
                else:
                    self._min_read_ts_cache = min(ts_list)
                self._min_read_ts_dirty = False
            return self._min_read_ts_cache

    def _check_conflict(self, txn: Transaction, commit_ts: int) -> bool:
        """
        OCC 冲突检测（first-commit-wins）。
        检查 read_set + write_set 中的所有 key 在 [read_ts, commit_ts)
        期间是否被其他事务修改。
        写-写冲突（两个事务都 put 同一 key 但都不先 read）也会被检测到。
        """
        # 合并读集合和写集合的 key（确保写-写冲突也被检测）
        all_keys = set(txn.read_set) | set(txn.write_set.keys())
        with self._commit_ts_lock:
            for key in all_keys:
                last_ts = self._last_commit_ts.get(key, 0)
                if last_ts > txn.read_ts:
                    # 有其他事务在 read_ts 后提交了修改
                    return False
        return True

    def _apply_to_memtable(self, write_set: dict, commit_ts: int):
        """将写集合应用到当前活跃 MemTable"""
        with self._memtable_lock:
            # 检查是否需要切换 MemTable
            if self._active_memtable.should_flush and self._immutable_memtable is None:
                self._active_memtable.mark_immutable()
                self._immutable_memtable = self._active_memtable
                self._active_memtable = MemTable(max_size=64 * 1024 * 1024)
                # 通知刷写线程
                with self._flush_cv:
                    self._flush_cv.notify()

            for key, (value, is_delete) in write_set.items():
                self._active_memtable.put(key, value, commit_ts, is_delete)

    def _read(self, key: bytes, read_ts: int) -> Optional[bytes]:
        """
        读取 key 在 read_ts 快照下的值。
        读取顺序：MemTable → Immutable → SSTables (L0→N)
        """
        # 1. 查活跃 MemTable
        with self._memtable_lock:
            val, is_del = self._active_memtable.get(key, read_ts)
            if val is not None or is_del:
                return None if is_del else val

            # 2. 查 Immutable MemTable
            if self._immutable_memtable:
                val, is_del = self._immutable_memtable.get(key, read_ts)
                if val is not None or is_del:
                    return None if is_del else val

        # 3. 查 SSTables
        # 先查 L0（文件可能重叠，需要全查）
        l0_tables = self._compaction_mgr.get_sstables_for_level(0)
        for sst in l0_tables:
            val, is_del = sst.get(key, read_ts)
            if val is not None or is_del:
                return None if is_del else val

        # 再查 L1+（文件不重叠，用二分查找）
        for level in range(1, MAX_LEVEL + 1):
            tables = self._compaction_mgr.get_sstables_for_level(level)
            # 二分查找可能包含 key 的 SSTable
            idx = self._binary_search_sstable(tables, key)
            if idx is not None:
                sst = tables[idx]
                val, is_del = sst.get(key, read_ts)
                if val is not None or is_del:
                    return None if is_del else val

        return None

    def _scan(self, start_key: bytes, end_key: bytes, read_ts: int) -> Iterator[Tuple[bytes, bytes]]:
        """范围扫描"""
        results: Dict[bytes, Tuple[bytes, int, bool]] = {}  # key -> (value, 最大时间戳, is_delete)

        def merge_result(key, value, ts, is_del):
            if key not in results or ts > results[key][1]:
                results[key] = (value, ts, is_del)

        # 1. MemTable
        with self._memtable_lock:
            for key, value in self._active_memtable.scan(start_key, end_key, read_ts):
                merge_result(key, value, read_ts, False)
            if self._immutable_memtable:
                for key, value in self._immutable_memtable.scan(start_key, end_key, read_ts):
                    merge_result(key, value, read_ts, False)

        # 2. SSTables
        for sst in self._compaction_mgr.get_all_sstables():
            if not (sst.max_key < start_key or end_key <= sst.min_key):
                for key, value in sst.scan(start_key, end_key, read_ts):
                    merge_result(key, value, read_ts, False)

        # 输出（排序）
        for key in sorted(results.keys()):
            value, ts, is_del = results[key]
            if not is_del:
                yield key, value

    def _binary_search_sstable(self, tables: List[SSTable], key: bytes) -> Optional[int]:
        """二分查找可能包含 key 的 SSTable"""
        if not tables:
            return None
        lo, hi = 0, len(tables) - 1
        while lo <= hi:
            mid = (lo + hi) // 2
            sst = tables[mid]
            if sst.min_key <= key <= sst.max_key:
                return mid
            elif key < sst.min_key:
                hi = mid - 1
            else:
                lo = mid + 1
        return None

    def _flush_loop(self):
        """后台刷写循环：将 Immutable MemTable 刷写为 SSTable"""
        while self._flush_running:
            imm = None
            with self._memtable_lock:
                if self._immutable_memtable:
                    imm = self._immutable_memtable

            if imm is None:
                with self._flush_cv:
                    self._flush_cv.wait(timeout=1.0)
                continue

            try:
                self._flush_immutable(imm)
            except Exception as e:
                logger.warning(f"刷写错误: {e}")

            with self._memtable_lock:
                if self._immutable_memtable is imm:
                    self._immutable_memtable = None

    def _flush_immutable(self, imm: MemTable):
        """将不可变 MemTable 刷写为 SSTable"""
        entries = imm.get_all_entries()
        if not entries:
            return

        ts = int(time.time() * 1000000)
        filepath = os.path.join(self.data_dir, f"sst_0_{ts}_{imm.id}.sst")

        sst = SSTable.build(filepath, entries, level=0, seq_no=imm.id)

        # 添加到 L0
        self._compaction_mgr.add_sstable(sst, level=0)

    def compact(self, level: int = 0):
        """手动触发 Compaction"""
        if level == -1:
            # 全量合并，完成后截断 WAL（数据已全部在 SSTable 中）
            self._compaction_mgr.major_compact()
            try:
                self._wal_writer.truncate()
                logger.info("major_compact 完成，WAL 已截断")
                # compact(level=-1) 后的 WAL 截断：全量合并后截断 WAL，
                # 但 keep_ts 已写入新 SSTable，后续启动时无需依赖旧 WAL 恢复，逻辑正确。
            except Exception as e:
                logger.warning(f"WAL 截断失败: {e}")
        else:
            # 触发指定层级合并
            if level == 0:
                self._compaction_mgr._compact_l0()
            else:
                self._compaction_mgr._compact_level(level)

    def _recover(self):
        """
        崩溃恢复。
        1. 扫描 WAL，重建事务状态
        2. 重放已提交事务的数据到 MemTable
        3. 扫描已有 SSTable 文件，重建层级结构

        后续可探索：增量 Checkpoint，定期保存内存状态，
        加速崩溃恢复，避免全量重放 WAL。
        """
        if self._recovered:
            return

        wal_path = os.path.join(self.data_dir, "wal.log")
        reader = WALReader(wal_path)
        records, valid = reader.read_all()

        # 即使 WAL 不完整，也尝试恢复
        if records:
            self._recover_from_wal(records)

        # 扫描已有 SSTable 文件
        self._recover_sstables()

        # 更新时间戳
        self._ts_allocator.set_at_least(
            max(list(self._last_commit_ts.values()) if self._last_commit_ts else [1])
        )

        self._recovered = True

    def _recover_from_wal(self, records: List[WALRecord]):
        """
        从 WAL 记录中恢复。
        策略：
        - 已提交事务的数据：重做到 MemTable
        - 未提交事务的数据：丢弃
        """
        # 第一遍：找到所有已提交的事务
        committed_txns: Set[int] = set()
        rolledback_txns: Set[int] = set()

        for rec in records:
            if rec.type == WAL_COMMIT:
                committed_txns.add(rec.txn_id)
            elif rec.type == WAL_ROLLBACK:
                rolledback_txns.add(rec.txn_id)

        # 第二遍：重放已提交事务的写操作
        for rec in records:
            if rec.type in (WAL_PUT, WAL_DELETE) and rec.txn_id in committed_txns:
                self._active_memtable.put(rec.key, rec.value, rec.timestamp, rec.is_delete)
                with self._commit_ts_lock:
                    if rec.timestamp > self._last_commit_ts.get(rec.key, 0):
                        self._last_commit_ts[rec.key] = rec.timestamp

    def _recover_sstables(self):
        """
        扫描数据目录，恢复已存在的 SSTable 文件。
        WAL 恢复与 keep_ts：恢复时 SSTable 的 keep_ts 被保留，
        不影响恢复过程。WAL 重放的数据通过 _recover_from_wal 写入 MemTable，
        SSTable 的 keep_ts 仅用于后续 Compaction GC 的阈值判断。
        """
        for fname in os.listdir(self.data_dir):
            if fname.endswith('.sst'):
                filepath = os.path.join(self.data_dir, fname)
                sst = SSTable(filepath)
                if sst.open():
                    self._compaction_mgr.add_sstable(sst, level=sst.level)
                else:
                    # 损坏的 SSTable，删除
                    try:
                        os.remove(filepath)
                    except OSError:
                        pass

    def start(self):
        """启动引擎（初始化恢复 + 后台任务）"""
        if not self._recovered:
            self._recover()
        self._start_background_tasks()

    def stop(self):
        """优雅关闭引擎"""
        self._stop_background_tasks()
        self._wal_writer.close()

    def close(self):
        """关闭引擎（别名）"""
        self.stop()

    # 统计信息
    def stats(self) -> dict:
        """返回引擎状态统计"""
        s = {
            "活跃MemTable大小": self._active_memtable.size if self._active_memtable else 0,
            "活跃MemTable键数": len(self._active_memtable) if self._active_memtable else 0,
            "存在不可变MemTable": self._immutable_memtable is not None,
            "不可变MemTable大小": self._immutable_memtable.size if self._immutable_memtable else 0,
            "活跃事务数": len(self._active_txns),
            "快照句柄数": len(self._snapshot_handles),
            "Compaction总次数": self._compaction_mgr.total_compactions,
            "当前时间戳": self._ts_allocator.current(),
        }
        if self._group_commit_mgr:
            s["组提交同步次数"] = self._group_commit_mgr.total_syncs
            s["组提交总数"] = self._group_commit_mgr.total_commits
            s["平均批次大小"] = f"{self._group_commit_mgr.avg_batch_size:.1f}"
        return s
