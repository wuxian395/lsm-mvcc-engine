"""
Compaction 后台合并模块。
实现 Leveled Compaction 策略：
- L0: 文件可重叠（直接从 Immutable MemTable 刷写而来）
- L1+: 按 Key 范围不重叠，每层有大小限制（L1 = 10MB, L2 = 100MB, ... 10x 增长）

Compaction 触发条件：
- L0 文件数超过阈值（默认 4 个）
- 某层总大小超过限制

后续可探索：自适应 Compaction 限速，根据写入压力动态调整合并速度，避免写停顿。
"""

import os
import struct
import threading
import time
import heapq
import logging
from typing import List, Optional, Tuple, TYPE_CHECKING
from sstable import SSTable

if TYPE_CHECKING:
    from engine import Engine

# 层级大小倍率
LEVEL_SIZE_MULTIPLIER = 10
# 基础大小 (L1)
BASE_LEVEL_SIZE = 10 * 1024 * 1024  # 10MB
# L0 文件数阈值
L0_FILE_LIMIT = 4
# 最大层级
MAX_LEVEL = 7

# GC：每个 key 最多保留的版本数（防止长事务导致无限堆积）
MAX_VERSIONS_PER_KEY = 16


class CompactionManager:
    """
    管理 SSTable 层级和后台合并。
    后台线程持续监控并触发 Compaction。
    """

    def __init__(self, engine: 'Engine', data_dir: str):
        self.engine = engine
        self.data_dir = data_dir
        # 层级结构: levels[level] = [(seq_no, SSTable), ...]
        self.levels: List[List[Tuple[int, SSTable]]] = [[] for _ in range(MAX_LEVEL + 1)]
        self._lock = threading.Lock()
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._seq_counter = 0
        self._compacting = False
        self._compaction_cv = threading.Condition(self._lock)
        # 统计
        self.total_compactions = 0
        self.total_bytes_written = 0

    def start(self):
        """启动后台 Compaction 线程"""
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._compaction_loop, daemon=True, name="compaction-worker")
        self._thread.start()

    def stop(self):
        """停止后台 Compaction 线程"""
        self._running = False
        with self._lock:
            self._compaction_cv.notify_all()
        if self._thread:
            self._thread.join(timeout=5)

    def add_sstable(self, sst: SSTable, level: int = 0):
        """向指定层级添加 SSTable"""
        with self._lock:
            seq = self._seq_counter
            self._seq_counter += 1
            sst.level = level
            sst.seq_no = seq
            self.levels[level].append((seq, sst))

            # 按 seq_no 排序（level 0 需要按新旧排序）
            if level == 0:
                self.levels[0].sort(key=lambda x: x[0])

            # 通知后台线程检查是否需要 Compaction
            self._compaction_cv.notify()

    def remove_sstable(self, sst: SSTable):
        """从层级中移除 SSTable"""
        with self._lock:
            level = sst.level
            if 0 <= level <= MAX_LEVEL:
                self.levels[level] = [(s, t) for s, t in self.levels[level] if t.filepath != sst.filepath]
                try:
                    os.remove(sst.filepath)
                except OSError:
                    pass

    def needs_compaction(self) -> Optional[int]:
        """
        检查是否需要 Compaction。
        返回需要 Compaction 的源层级，或 None。
        若正在 Compaction 中则返回 None，避免重入。
        """
        with self._lock:
            # 防止并发 Compaction
            if self._compacting:
                return None

            # L0: 检查文件数
            if len(self.levels[0]) >= L0_FILE_LIMIT:
                return 0

            # L1+: 检查层级大小
            for level in range(1, MAX_LEVEL):
                level_size = self._level_size(level)
                limit = BASE_LEVEL_SIZE * (LEVEL_SIZE_MULTIPLIER ** (level - 1))
                if level_size > limit:
                    return level

        return None

    def _level_size(self, level: int) -> int:
        """计算某层所有 SSTable 的总大小"""
        total = 0
        for _, sst in self.levels[level]:
            total += sst._file_size
        return total

    def _compaction_loop(self):
        """后台 Compaction 主循环"""
        while self._running:
            source_level = self.needs_compaction()
            if source_level is None:
                with self._lock:
                    self._compaction_cv.wait(timeout=1.0)
                continue

            try:
                if source_level == 0:
                    self._compact_l0()
                else:
                    self._compact_level(source_level)
            except Exception as e:
                # 记录错误但不崩溃
                logging.getLogger("LSMEngine").warning(f"Compaction 错误: {e}")

    def _compact_l0(self):
        """合并 L0 的所有文件到 L1"""
        with self._lock:
            if len(self.levels[0]) < L0_FILE_LIMIT:
                return
            l0_files = list(self.levels[0])
            self.levels[0] = []
            self._compacting = True
            # 快照 keep_ts = max(所有 L0 输入文件的 keep_ts, 当前 min_snapshot_ts)
            # keep_ts 向上传播：合并时取 max 可能导致 keep_ts 持续增大，
            # 但不影响正确性，仅可能略微降低 GC 效率（保留更多历史版本）。
            # 这是安全换效率的权衡。
            max_l0_keep = max((t.keep_ts for _, t in l0_files), default=0)
            current_min_ts = self.engine._min_snapshot_ts()
            keep_ts = max(max_l0_keep, current_min_ts)

        try:
            # 收集 L0 所有文件的数据（使用快照的 keep_ts 进行 GC）
            all_entries = self._collect_entries(l0_files, keep_ts)

            if not all_entries:
                # 没有有效数据，恢复 L0 文件
                with self._lock:
                    self.levels[0] = l0_files
                return

            # 找出与 L1 重叠的文件
            with self._lock:
                overlapping_l1 = self._find_overlapping(all_entries[0][0], all_entries[-1][0], 1)
                for s in overlapping_l1:
                    self.levels[1] = [(i, t) for i, t in self.levels[1] if t.filepath != s.filepath]

            # 合并 L1 重叠文件的数据，同时收集 L1 的 keep_ts
            max_l1_keep = 0
            for _, sst in overlapping_l1:
                entries = self._collect_sstable_entries(sst)
                all_entries = self._merge_entries(all_entries, entries)
                if sst.keep_ts > max_l1_keep:
                    max_l1_keep = sst.keep_ts
            keep_ts = max(keep_ts, max_l1_keep)

            # 使用更新后的 keep_ts 再次 GC（合并 L1 数据后可能有更多可回收版本）
            all_entries = self._gc_entries(dict(all_entries), keep_ts)
            all_entries = sorted(all_entries.items())

            # 生成新的 L1 SSTable（携带 keep_ts 水位）
            output_path = self._new_sstable_path(1)
            new_sst = SSTable.build(output_path, all_entries, level=1,
                                    seq_no=self._seq_counter, keep_ts=keep_ts)

            with self._lock:
                self._seq_counter += 1
                self.levels[1].append((new_sst.seq_no, new_sst))
                # 按 key 排序（用于二分查找）
                self.levels[1].sort(key=lambda x: x[1].min_key)
                self.total_compactions += 1

            # 删除旧文件
            for _, sst in l0_files:
                sst.close()
                try:
                    os.remove(sst.filepath)
                except OSError:
                    pass
            for _, sst in overlapping_l1:
                sst.close()
                try:
                    os.remove(sst.filepath)
                except OSError:
                    pass

        finally:
            with self._lock:
                self._compacting = False

    def _compact_level(self, level: int):
        """合并指定层级的文件"""
        if level >= MAX_LEVEL:
            return

        with self._lock:
            level_files = list(self.levels[level])
            if not level_files:
                return
            # 选择第一个文件（或最大的文件）
            target_idx = 0
            target = level_files[target_idx]
            self.levels[level] = [(i, t) for i, t in self.levels[level] if t.filepath != target[1].filepath]
            self._compacting = True
            # 快照 keep_ts = max(源文件 keep_ts, 当前 min_snapshot_ts)
            keep_ts = max(target[1].keep_ts, self.engine._min_snapshot_ts())

        try:
            target_sst = target[1]
            all_entries = self._collect_sstable_entries(target_sst)

            # 找到下一层中重叠的文件
            with self._lock:
                overlapping_next = self._find_overlapping(target_sst.min_key, target_sst.max_key, level + 1)
                for s in overlapping_next:
                    self.levels[level + 1] = [(i, t) for i, t in self.levels[level + 1] if t.filepath != s.filepath]

            # 合并，同时更新 keep_ts
            max_next_keep = 0
            for _, sst in overlapping_next:
                entries = self._collect_sstable_entries(sst)
                all_entries = self._merge_entries(all_entries, entries)
                if sst.keep_ts > max_next_keep:
                    max_next_keep = sst.keep_ts
            keep_ts = max(keep_ts, max_next_keep)

            # GC：回收合并后的旧版本
            all_entries = self._gc_entries(dict(all_entries), keep_ts)
            all_entries = sorted(all_entries.items())

            # 生成新文件（携带 keep_ts 水位）
            output_path = self._new_sstable_path(level + 1)
            new_sst = SSTable.build(output_path, all_entries, level=level + 1,
                                    seq_no=self._seq_counter, keep_ts=keep_ts)

            with self._lock:
                self._seq_counter += 1
                self.levels[level + 1].append((new_sst.seq_no, new_sst))
                self.levels[level + 1].sort(key=lambda x: x[1].min_key)
                self.total_compactions += 1

            # 删除旧文件
            target_sst.close()
            try:
                os.remove(target_sst.filepath)
            except OSError:
                pass
            for _, sst in overlapping_next:
                sst.close()
                try:
                    os.remove(sst.filepath)
                except OSError:
                    pass

        finally:
            with self._lock:
                self._compacting = False

    def _collect_entries(self, files: List[Tuple[int, SSTable]], keep_ts: int = None):
        """收集多个 SSTable 中的所有条目，并执行 GC 回收旧版本。
        keep_ts: GC 水位时间戳，若为 None 则自动获取当前 min_snapshot_ts。"""
        all_entries: dict = {}
        for _, sst in sorted(files, key=lambda x: x[0]):
            self._collect_from_sstable(sst, all_entries)
        # 执行 GC：回收旧版本
        all_entries = self._gc_entries(all_entries, keep_ts)
        # 转换为 sorted list of (key, versions)
        result = sorted(all_entries.items())
        return result

    def _collect_sstable_entries(self, sst: SSTable):
        """收集单个 SSTable 的所有条目"""
        entries: dict = {}
        self._collect_from_sstable(sst, entries)
        return sorted(entries.items())

    def _collect_from_sstable(self, sst: SSTable, entries: dict):
        """从 SSTable 提取数据合并到 entries dict（支持前缀压缩格式）"""
        if sst._mmap is None:
            return
        offset = sst.data_offset
        end_offset = offset + sst.data_size
        prev_key = b''

        while offset + 8 <= end_offset and offset < len(sst._mmap):
            # 读取前缀压缩条目头: shared_len(2B), suffix_len(2B), value_len(4B)
            shared_len, suffix_len, value_len = struct.unpack(
                '<HHI', sst._mmap[offset:offset + 8])
            offset += 8

            if offset + suffix_len > end_offset:
                break
            suffix = sst._mmap[offset:offset + suffix_len]
            offset += suffix_len

            # 重构完整 key
            key = prev_key[:shared_len] + suffix
            prev_key = key

            if offset + value_len + 8 + 1 > end_offset:
                break
            value = sst._mmap[offset:offset + value_len] if value_len > 0 else b''
            offset += value_len
            timestamp = struct.unpack('<Q', sst._mmap[offset:offset + 8])[0]
            offset += 8
            is_delete = struct.unpack('<?', sst._mmap[offset:offset + 1])[0]
            offset += 1

            if key not in entries:
                entries[key] = []
            # 插入时保持降序
            version_entry = (timestamp, value, is_delete)
            inserted = False
            for i, (ts, _, _) in enumerate(entries[key]):
                if ts < timestamp:
                    entries[key].insert(i, version_entry)
                    inserted = True
                    break
                elif ts == timestamp:
                    entries[key][i] = version_entry
                    inserted = True
                    break
            if not inserted:
                entries[key].append(version_entry)

    def _merge_entries(self, a, b):
        """合并两个有序条目列表"""
        result = {}
        for key, versions in a:
            result[key] = versions
        for key, versions in b:
            if key not in result:
                result[key] = versions
            else:
                # 合并版本
                merged = result[key]
                for ts, val, is_del in versions:
                    inserted = False
                    for i, (mts, _, _) in enumerate(merged):
                        if mts < ts:
                            merged.insert(i, (ts, val, is_del))
                            inserted = True
                            break
                        elif mts == ts:
                            merged[i] = (ts, val, is_del)
                            inserted = True
                            break
                    if not inserted:
                        merged.append((ts, val, is_del))
        return sorted(result.items())

    def _gc_entries(self, entries: dict, min_ts: int = None) -> dict:
        """
        GC 空间回收：丢弃不再需要的旧版本。
        
        安全性约束（不可违反）：
          1. 所有 timestamp >= min_ts 的版本必须保留（活跃快照依赖它们）
          2. timestamp < min_ts 中最多保留 1 + (MAX_VERSIONS_PER_KEY - 活跃版本数) 个历史版本
          3. 若最新版本是删除标记且 delete_ts < min_ts，可完全移除该 key
        
        min_ts: 若为 None，自动从 engine._min_snapshot_ts() 获取
        
        防膨胀：长事务导致 min_ts 很小时，通过上限保护限制单个 key 的版本堆积。
        截断 永远不触碰 timestamp >= min_ts 的版本，确保快照隔离不被破坏。
        """
        if min_ts is None:
            min_ts = self.engine._min_snapshot_ts()
        max_versions = MAX_VERSIONS_PER_KEY
        result = {}
        discarded_count = 0
        capped_count = 0

        for key, versions in entries.items():
            if not versions:
                continue
            # versions 按时间戳降序排列（最新在前）
            # 第 1 步：分类——活跃版本 vs 历史版本
            active = []   # timestamp >= min_ts（必须全部保留）
            old = []      # timestamp < min_ts（可选择性保留）

            for ts, val, is_del in versions:
                if ts >= min_ts:
                    active.append((ts, val, is_del))
                else:
                    old.append((ts, val, is_del))

            # 第 2 步：选择保留的历史版本数
            # 至少保留 1 个历史版本（作为快照基础），最多不超过剩余配额
            active_count = len(active)
            old_quota = max(1, max_versions - active_count)  # 历史版本保留上限
            kept_old = old[:old_quota]
            discarded_count += max(0, len(old) - len(kept_old))
            capped_count += max(0, len(old) - old_quota)

            # 第 3 步：合并结果（活跃版本 + 精选历史版本）
            kept = active + kept_old

            if kept:
                latest_ts, latest_val, latest_is_del = kept[0]
                if latest_is_del and latest_ts < min_ts:
                    # 删除发生在所有活跃快照之前 → 所有事务都已知 key 被删除
                    # 可完全移除该 key（包括墓碑），节省空间
                    discarded_count += len(kept)
                    continue
                result[key] = kept

        total_discarded = discarded_count
        if total_discarded > 0 or capped_count > 0:
            log_parts = [f"回收 {total_discarded} 个旧版本 (min_ts={min_ts}, keys={len(entries)})"]
            if capped_count > 0:
                log_parts.append(f"[上限截断 {capped_count} 个]")
            logging.getLogger("LSMEngine").info(" ".join(log_parts))
        return result

    def _find_overlapping(self, start_key: bytes, end_key: bytes, level: int):
        """找到与 [start_key, end_key] 重叠的指定层文件"""
        overlapping = []
        for _, sst in self.levels[level]:
            if not (sst.max_key < start_key or end_key < sst.min_key):
                overlapping.append((0, sst))
        return overlapping

    def _new_sstable_path(self, level: int) -> str:
        """生成新的 SSTable 文件路径"""
        ts = int(time.time() * 1000000)
        return os.path.join(self.data_dir, f"sst_{level}_{ts}_{self._seq_counter}.sst")

    def major_compact(self):
        """手动触发全量合并（将所有层合并到最后一层，含 GC 回收）"""
        with self._lock:
            all_files = []
            for level in range(MAX_LEVEL + 1):
                all_files.extend(self.levels[level])
                self.levels[level] = []

        if not all_files:
            return

        # 快照 keep_ts = max(所有输入文件的 keep_ts, 当前 min_snapshot_ts)
        max_input_keep = max((t.keep_ts for _, t in all_files), default=0)
        keep_ts = max(max_input_keep, self.engine._min_snapshot_ts())

        all_entries = self._collect_entries(all_files, keep_ts)

        output_path = self._new_sstable_path(MAX_LEVEL)
        new_sst = SSTable.build(output_path, all_entries, level=MAX_LEVEL,
                                seq_no=self._seq_counter, keep_ts=keep_ts)

        with self._lock:
            self._seq_counter += 1
            self.levels[MAX_LEVEL].append((new_sst.seq_no, new_sst))
            self.total_compactions += 1

        for _, sst in all_files:
            sst.close()
            try:
                os.remove(sst.filepath)
            except OSError:
                pass

    def get_sstables_for_level(self, level: int) -> List[SSTable]:
        """获取指定层级的所有 SSTable（按读取顺序）"""
        with self._lock:
            if level == 0:
                # L0: 从新到旧
                return [t for _, t in sorted(self.levels[0], key=lambda x: x[0], reverse=True)]
            else:
                return [t for _, t in self.levels[level]]

    def get_all_sstables(self) -> List[SSTable]:
        """获取所有 SSTable（按读取优先级排序）"""
        result = []
        with self._lock:
            # L0 先（新数据优先）
            result.extend(t for _, t in sorted(self.levels[0], key=lambda x: x[0], reverse=True))
            # 然后逐层
            for level in range(1, MAX_LEVEL + 1):
                result.extend(t for _, t in self.levels[level])
        return result

    def is_compacting(self) -> bool:
        return self._compacting

