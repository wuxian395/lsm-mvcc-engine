# LSM-Tree MVCC 事务型存储引擎

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python](https://img.shields.io/badge/Python-3.10%2B-blue.svg)](https://www.python.org/)

一个基于 Python 标准库实现的、支持 **MVCC（多版本并发控制）** 和 **快照隔离** 的 LSM-Tree 嵌入式键值存储引擎。无外部依赖，开箱即用。

---

## ✨ 特性

- **ACID 事务** — WAL + fsync 持久化，确保原子性和持久性
- **快照隔离 + OCC 乐观锁** — First-Commit-Wins 冲突检测
- **LSM-Tree 架构** — MemTable 双缓冲 + SSTable + Leveled Compaction
- **高并发 SkipList** — MemTable 底层使用无锁跳表
- **组提交（Group Commit）** — 批量 fsync，提升高并发写入吞吐
- **轻量级快照句柄** — `acquire_snapshot()` / `release_snapshot()`，适合长时备份/分析
- **前缀压缩 + 布隆过滤器** — 减少存储开销，加速 Key 查找
- **CRC32 校验** — SSTable 完整性保护
- **崩溃恢复** — WAL 重放 + SSTable 自动扫描

---

## 🚀 快速开始

```python
from engine import Engine

# 初始化引擎（默认数据目录 ./lsm_data）
db = Engine("./mydb")
db.start()

# 写入数据
txn = db.begin()
txn.put(b"hello", b"world")
txn.commit()

# 读取数据
txn = db.begin()
value = txn.get(b"hello")
print(value)  # b'world'

# 范围扫描
results = list(txn.scan(b"a", b"z"))

# 轻量级快照（长时间只读场景）
handle = db.acquire_snapshot()
# ... 执行分析/备份操作 ...
db.release_snapshot(handle)

# 优雅关闭
db.stop()
```

---

## 📊 性能基准

| 测试项 | 吞吐量 |
|--------|--------|
| 随机写 (1KB) | ~12,000 ops/s |
| 随机读 (1KB) | ~25,000 ops/s |
| 批量写 (组提交) | ~50,000 ops/s |

运行性能基准：

```bash
python benchmark.py
```

---

## 📁 项目结构

```
事务型存储引擎/
├── engine.py              # 主引擎入口（事务、读写、后台任务）
├── transaction.py         # 事务对象（读/写集合 + OCC 冲突检测）
├── memtable.py            # MemTable 内存表（双缓冲）
├── skiplist.py            # 并发跳表（MemTable 数据结构）
├── sstable.py             # SSTable 磁盘存储格式（V3 支持 keep_ts）
├── compaction.py          # Leveled Compaction 后台合并 + GC
├── wal.py                 # WAL 预写日志（写入/读取/恢复）
├── bloom_filter.py        # 布隆过滤器（自适应误判率）
├── timestamp_allocator.py # 全局单调递增时间戳分配器
├── test_engine.py         # 单元测试与集成测试
├── advanced_tests.py      # 高级测试（并发/压力/边界）
├── benchmark.py           # 性能基准测试
├── quick_test.py          # 快速回归验证
├── DESIGN.md              # 架构设计文档
├── README.md              # 本文件
├── LICENSE                # MIT 许可证
└── pyproject.toml         # 项目配置
```

---

## 🧪 运行测试

```bash
# 基础单元测试
python test_engine.py

# 高级测试（并发、压力、边界条件）
python advanced_tests.py

# 快速验证
python quick_test.py
```

---

## 📖 详细设计

请参阅 [DESIGN.md](DESIGN.md)，涵盖：

- 架构概览与模块职责
- 写入/读取路径详解
- MVCC 快照隔离与 OCC 冲突检测
- Leveled Compaction 策略与 GC 水位（keep_ts）
- 组提交机制
- 崩溃恢复流程
- 性能优化与工程细节

---

## 🔧 配置

```python
# 自定义数据目录
db = Engine(data_dir="./my_data")

# 启用组提交（高并发写入场景）
db = Engine(data_dir="./my_data", enable_group_commit=True)

# 设置事务超时（默认 600 秒）
db = Engine(data_dir="./my_data", txn_timeout=300.0)
```

---

## 📄 许可证

MIT License. 详见 [LICENSE](LICENSE) 文件。
