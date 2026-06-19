# LSM-Tree MVCC 事务型存储引擎 - 设计文档

## 1. 架构概览

```
┌─────────────────────────────────────────────────┐
│                    Engine API                    │
│         begin() / compact() / stats()           │
├─────────────────────────────────────────────────┤
│              Transaction Manager                 │
│     Snapshot Isolation + OCC Conflict Detection │
├──────────────┬──────────────────────────────────┤
│   WAL Writer │         MemTable (SkipList)       │
│  (fsync)     │    Active ← → Immutable (flush)   │
├──────────────┴──────────────────────────────────┤
│            Compaction Manager                    │
│     Leveled Compaction (L0 ~ Lmax)              │
├─────────────────────────────────────────────────┤
│           SSTable Files (L0 ~ Lmax)             │
│     Data Blocks + Index Blocks + Bloom Filters  │
└─────────────────────────────────────────────────┘
```

### 模块职责

| 模块 | 文件 | 职责 |
|------|------|------|
| SkipList | `skiplist.py` | 并发跳表，MemTable 底层数据结构 |
| BloomFilter | `bloom_filter.py` | 布隆过滤器，快速排除不存在的 Key |
| TimestampAllocator | `timestamp_allocator.py` | 全局单调递增时间戳分配 |
| WAL | `wal.py` | 预写日志，保证持久性与崩溃恢复 |
| MemTable | `memtable.py` | 内存表，跳表 + MVCC 多版本 |
| SSTable | `sstable.py` | 磁盘有序表，含索引和 Bloom |
| Transaction | `transaction.py` | 事务对象，快照隔离 + OCC |
| Compaction | `compaction.py` | Leveled 合并策略 |
| Engine | `engine.py` | 主引擎，协调整体流程 |

## 2. 并发控制协议

### 2.1 快照隔离 (Snapshot Isolation)

采用 **MVTO (Multi-Version Timestamp Ordering)** 变体：

- **读操作**：事务开始时获取 `read_ts`（快照时间戳），所有读操作只能看到 `timestamp <= read_ts` 且已提交的版本。
- **写操作**：暂存到事务本地 write_set，提交时才分配 `commit_ts` 并写入。
- **版本可见性规则**：对给定 key，找 `timestamp <= read_ts` 的最大 timestamp 版本。

```
时间线示例:
  T1: begin() -> read_ts=100
  T2: begin() -> read_ts=101
  T2: put("X", "v2"), commit() -> commit_ts=102
  T1: get("X") -> 看到 "v1" (timestamp=99)，因为 read_ts=100 < 102
```

### 2.2 OCC 冲突检测 (First-Commit-Wins)

- 事务维护 `read_set`（读过的所有 key）。
- 提交时，检查 `read_set` 中每个 key 的 `last_commit_ts`：
  - 若 `last_commit_ts[key] > txn.read_ts`，说明在事务开始后有其他事务修改了该 key → **冲突，回滚**。
  - 否则，提交成功。
- 只读事务永远不会冲突（read_set 中的 key 未被本事务修改，冲突检测通过）。

**写倾斜 (Write Skew) 处理**：当前实现采用 first-commit-wins 策略检测读-写冲突。对于经典写倾斜场景（两个事务分别读不同 key 但条件相关），会通过 read_set 检测捕获。如需更强的可串行化保证，可加入谓词锁。

### 2.3 时间戳分配

```python
class TimestampAllocator:
    def allocate(self) -> int:
        # 线程安全，每次递增 1
        with lock: self._ts += 1; return self._ts
```

严格单调递增，保证全序关系。崩溃恢复时，从已提交数据中恢复最大时间戳。

## 3. 持久化与崩溃恢复

### 3.1 WAL (Write-Ahead Log)

**写路径**：
```
Transaction.commit()
  → 1. 分配 commit_ts
  → 2. OCC 冲突检测
  → 3. 写 WAL: [PUT/DELETE records] + [COMMIT record]
  → 4. fsync WAL
  → 5. 应用到 MemTable
  → 6. 返回成功
```

**WAL 记录格式**：
```
[4B: type][4B: txn_id][8B: timestamp][4B: key_len][key][4B: value_len][value][1B: is_delete][4B: CRC32]
```

记录类型：
- `PUT(1)`: 写入操作
- `DELETE(2)`: 删除操作
- `COMMIT(3)`: 事务提交标记
- `ROLLBACK(4)`: 事务回滚标记
- `BEGIN(5)`: 事务开始标记

### 3.2 崩溃恢复流程

1. **扫描 WAL**：读取所有有效记录（CRC32 校验）。
2. **识别已提交事务**：收集所有 COMMIT 记录的 txn_id。
3. **重放**：只重放已提交事务的 PUT/DELETE 记录到 MemTable。
4. **丢弃未提交**：无 COMMIT 记录的事务数据自动丢弃。
5. **扫描 SSTable**：恢复已有的 SSTable 文件到层级结构。
6. **更新时间戳**：确保时间戳分配器不低于已提交的最大 timestamp。

### 3.3 MemTable 双缓冲

```
Active MemTable (可读写)
     ↓ size >= 64MB
Immutable MemTable (只读)
     ↓ 后台 flush 线程
SSTable (L0)
```

- 写请求永远只写入 Active MemTable，不阻塞。
- 刷写过程中，读请求可同时查 Active 和 Immutable。
- 使用 `RLock` 保证 MemTable 切换的原子性。

## 4. LSM-Tree 存储架构

### 4.1 MemTable

基于 **SkipList** 实现，特点：
- 节点级细粒度锁，支持高并发插入。
- 每个节点维护多版本列表 `[(timestamp, value, is_delete)]`，按 timestamp 降序。
- 逻辑删除 + 物理删除分离。
- 乐观并发：查找无锁，插入时锁前驱。

### 4.2 SSTable 格式

```
┌──────────────────┐
│ Header (52B)     │ magic, version, level, seq_no, key_count, 各块偏移
├──────────────────┤
│ min_key (变长)    │
├──────────────────┤
│ max_key (变长)    │
├──────────────────┤
│ Bloom Filter     │ 误判率 1%，双哈希法生成 k 个哈希
├──────────────────┤
│ Index Block      │ [key_len:4][last_key][block_offset:8]...
├──────────────────┤
│ Data Block 0     │ [key_len:4][key][value_len:4][value][timestamp:8][is_delete:1]...
├──────────────────┤
│ Data Block 1     │
├──────────────────┤
│ ...              │
├──────────────────┤
│ Footer (48B)     │ bloom/index/data 各块的绝对偏移和大小
└──────────────────┘
```

**设计要点**：
- 数据块大小 ≈ 4KB，平衡 I/O 粒度与索引精度。
- 使用 `mmap` 映射整个文件，利用 OS 页缓存。
- 索引块支持 `bisect` 二分查找快速定位数据块。
- Bloom Filter 预过滤，避免无效磁盘读取。
- Footer 放在文件末尾，支持追加式元数据扩展。

### 4.3 读路径

```
get(key, read_ts):
  1. Active MemTable.get(key, read_ts)  → 找到则返回
  2. Immutable MemTable.get(key, read_ts) → 找到则返回
  3. L0 SSTables (逐个查，文件可重叠)
     → Bloom Filter 预过滤
     → Index 二分定位数据块
     → 数据块内顺序查找
  4. L1~Lmax SSTables (二分定位单个文件)
     → 同上流程
```

### 4.4 Compaction 策略

**Leveled Compaction**（参考 RocksDB）：

| 层级 | 特点 | 大小限制 |
|------|------|----------|
| L0 | 文件 Key Range 可重叠 | 文件数 ≤ 4 |
| L1 | Key Range 不重叠 | 10 MB |
| L2 | Key Range 不重叠 | 100 MB |
| L3+ | Key Range 不重叠 | 10x 增长 |

**触发条件**：
- L0 文件数 ≥ 4 → 合并 L0 全部文件到 L1
- 某层级总大小超过限制 → 选择该层一个文件与下一层重叠文件合并

**合并流程**：
1. 收集源文件和目标层重叠文件的所有条目。
2. 按 key 归并排序，相同 key 保留所有版本。
3. 生成新的 SSTable 写入下一层。
4. Atomically 替换层级文件引用。
5. 删除旧文件。

**并发安全**：
- Compaction 与读写并发：SSTable 文件替换使用锁保护。
- 读操作在 Compaction 期间仍可访问旧文件（mmap 不阻塞）。
- 使用 `_compacting` 标志防止重复触发。

## 5. 性能瓶颈与优化

### 5.1 已实现优化

1. **mmap I/O**：SSTable 读取使用 `mmap`，利用 OS 页缓存，减少系统调用。
2. **Bloom Filter**：误判率 1%，空间效率高，避免 99% 的无效磁盘读取。
3. **跳表并发**：节点级锁 + 无锁查找，多线程写入扩展性好。
4. **双缓冲 MemTable**：刷写不阻塞写入。
5. **批量提交**：大事务一次性 WAL + fsync，减少 I/O 次数。

### 5.2 可进一步优化

1. **WAL 组提交 (Group Commit)**：多个事务合并一次 fsync。
2. **前缀压缩**：SSTable 中相邻 key 共享前缀，减少存储。
3. **分层 Bloom Filter**：每层一个 Bloom Filter，快速跳过整层。
4. **Compaction 限速**：根据写入压力动态调整 Compaction 速率。
5. **无锁跳表 (Harris-Michael)**：完全无锁的 CAS 跳表，进一步降低竞争。

### 5.3 写放大分析

- 每次写入：1x WAL + 1x MemTable
- MemTable → L0：1x 刷写
- L0 → L1 Compaction：约 10x（L0 全量合并）
- Ln → Ln+1 Compaction：约 10x（层级倍率）
- **总写放大 ≈ 1 + 1 + 10 * compaction_passes**

### 5.4 读放大分析

- 最坏情况：查 Active MemTable + Immutable + 所有 L0 文件 + 每层 1 个文件
- L0 文件数限制为 4，层级上限为 7
- **最坏读放大 ≈ 2 + 4 + 7 = 13 次查找**
- Bloom Filter 可将大部分查找降为 1 次内存访问

## 6. API 使用示例

```python
from engine import Engine

engine = Engine("./data")
engine.start()

# 写入
txn = engine.begin()
txn.put(b"user:1", b'{"name":"Alice"}')
txn.put(b"user:2", b'{"name":"Bob"}')
txn.commit()

# 快照读
txn = engine.begin()
print(txn.get(b"user:1"))  # b'{"name":"Alice"}'

# 范围扫描
for key, value in txn.scan(b"user:1", b"user:3"):
    print(key, value)

# 删除
txn = engine.begin()
txn.delete(b"user:2")
txn.commit()

# 手动 Compaction
engine.compact(level=-1)  # -1 = 全量合并

engine.stop()
```

## 7. 测试策略

### 7.1 单元测试覆盖

- **基本 CRUD**：写入、读取、删除、覆盖写
- **事务 ACID**：提交、回滚、事务内读自己的写
- **快照隔离**：快照不看到并发写入
- **冲突检测**：写-写冲突、只读无冲突
- **范围扫描**：基本扫描、空扫描、含删除的扫描
- **崩溃恢复**：WAL 恢复已提交数据、未提交数据丢失
- **并发测试**：多线程读、并发计数器（验证一致性）

### 7.2 性能基准

- **随机写吞吐**：目标 ≥ 10k ops/s（1KB value）
- **随机读吞吐**：目标 ≥ 20k ops/s（90% 命中率）
- **事务延迟 p99**：< 50ms（冲突率 < 10%）

### 7.3 异常场景

- 进程崩溃恢复
- 磁盘空间不足
- 并发事务冲突
