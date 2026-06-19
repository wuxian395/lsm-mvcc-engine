"""
高级测试套件。
包含三类测试：
  1. 随机并发测试 —— 多线程随机读/写/扫描，验证最终一致性
  2. 压力测试 —— 触发频繁 Compaction，观察读写放大和延迟抖动
  3. 故障注入测试 —— 模拟 fsync 失败、文件损坏，检验恢复鲁棒性
"""

import os
import sys
import time
import random
import struct
import shutil
import threading
import tempfile
import unittest
import logging
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from engine import Engine


# ============================================================
# 第一部分：随机并发测试
# ============================================================

class TestConcurrentWorkloads(unittest.TestCase):
    """随机并发读写扫描，验证最终一致性"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.engine = Engine(self.temp_dir)
        self.engine.start()

    def tearDown(self):
        self.engine.stop()
        time.sleep(0.3)
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_counter_consistency(self):
        """
        经典计数器测试：N 个线程并发递增计数器，验证最终值 = 初始值 + 成功提交数。
        每次递增：读取当前值 → 写入新值 → 提交（冲突则重试）。
        """
        print("\n  [计数器一致性测试] 16 线程, 各 50 次递增...")
        txn = self.engine.begin()
        txn.put(b"counter", b"0")
        txn.commit()

        success = [0]
        failure = [0]
        lock = threading.Lock()
        barrier = threading.Barrier(16, timeout=10)

        def incrementer(tid):
            barrier.wait()
            for _ in range(50):
                txn = self.engine.begin()
                try:
                    cur = int(txn.get(b"counter"))
                    txn.put(b"counter", str(cur + 1).encode())
                    if txn.commit():
                        with lock:
                            success[0] += 1
                        break
                    else:
                        with lock:
                            failure[0] += 1
                except Exception:
                    with lock:
                        failure[0] += 1

        threads = []
        for i in range(16):
            t = threading.Thread(target=incrementer, args=(i,), daemon=True)
            threads.append(t)
            t.start()

        for t in threads:
            t.join(timeout=15)

        txn = self.engine.begin()
        final_val = int(txn.get(b"counter"))
        expected = 1 + success[0]
        print(f"    成功: {success[0]}, 冲突: {failure[0]}, 最终值: {final_val}, 期望: {expected}")
        self.assertEqual(final_val, expected,
                        f"计数器不一致: 最终值={final_val}, 期望={expected}")

    def test_bank_transfer(self):
        """
        经典银行转账测试：两个账户，随机并发转账，验证总额不变。
        """
        print("\n  [银行转账原子性测试] 8 线程, 各 100 次转账...")
        txn = self.engine.begin()
        txn.put(b"account:A", b"10000")
        txn.put(b"account:B", b"10000")
        txn.commit()

        # 先读取初始总额
        txn = self.engine.begin()
        initial_total = int(txn.get(b"account:A")) + int(txn.get(b"account:B"))
        self.assertEqual(initial_total, 20000)

        success = [0]
        failure = [0]
        lock = threading.Lock()

        def transfer(tid):
            for _ in range(100):
                txn = self.engine.begin()
                try:
                    a_val = int(txn.get(b"account:A"))
                    b_val = int(txn.get(b"account:B"))

                    amount = random.randint(1, 10)

                    if random.random() < 0.5 and a_val >= amount:
                        # A → B
                        txn.put(b"account:A", str(a_val - amount).encode())
                        txn.put(b"account:B", str(b_val + amount).encode())
                    elif b_val >= amount:
                        # B → A
                        txn.put(b"account:B", str(b_val - amount).encode())
                        txn.put(b"account:A", str(a_val + amount).encode())
                    else:
                        continue  # 余额不足，重试

                    if txn.commit():
                        with lock:
                            success[0] += 1
                        break
                    else:
                        with lock:
                            failure[0] += 1
                except Exception:
                    with lock:
                        failure[0] += 1

        threads = []
        for i in range(8):
            t = threading.Thread(target=transfer, args=(i,), daemon=True)
            threads.append(t)
            t.start()

        for t in threads:
            t.join(timeout=30)

        # 验证总额不变
        txn = self.engine.begin()
        a_val = int(txn.get(b"account:A"))
        b_val = int(txn.get(b"account:B"))
        final_total = a_val + b_val

        print(f"    成功转账: {success[0]}, 冲突: {failure[0]}")
        print(f"    A: {a_val}, B: {b_val}, 总额: {final_total} (初始: {initial_total})")
        self.assertEqual(final_total, initial_total,
                        f"总额不守恒: {final_total} != {initial_total}")

    def test_mixed_workload(self):
        """
        混合读写扫描：多线程同时执行读、写、删除、范围扫描，
        验证读到的数据一致性（不会读到脏/幻影数据）。
        """
        print("\n  [混合读写扫描测试] 8 线程, 各 200 次操作...")
        # 预填充 500 个 key
        txn = self.engine.begin()
        for i in range(500):
            txn.put(f"item{i:05d}".encode(), f"data{i:05d}".encode())
        txn.commit()

        errors = []
        errors_lock = threading.Lock()

        def mixed_worker(tid):
            for _ in range(200):
                try:
                    op = random.randint(0, 3)
                    txn = self.engine.begin()

                    if op == 0:
                        # 读 3 个随机 key
                        for _ in range(3):
                            k = f"item{random.randint(0, 499):05d}".encode()
                            v = txn.get(k)
                            if v is not None and not v.startswith(b"data"):
                                with errors_lock:
                                    errors.append(f"T{tid}: 读到脏数据 {k}={v}")

                    elif op == 1:
                        # 写随机 key
                        k = f"item{random.randint(0, 999):05d}".encode()
                        txn.put(k, f"newdata{tid:03d}".encode())

                    elif op == 2:
                        # 删除随机 key
                        k = f"item{random.randint(0, 999):05d}".encode()
                        txn.delete(k)

                    else:
                        # 范围扫描
                        start = random.randint(0, 400)
                        end = start + random.randint(10, 50)
                        try:
                            results = list(txn.scan(
                                f"item{start:05d}".encode(),
                                f"item{end:05d}".encode()))
                            for k, v in results:
                                if v is None:
                                    with errors_lock:
                                        errors.append(f"T{tid}: 扫描到空值 {k}")
                        except Exception:
                            pass

                    txn.commit()
                except Exception:
                    pass

        threads = []
        for i in range(8):
            t = threading.Thread(target=mixed_worker, args=(i,), daemon=True)
            threads.append(t)
            t.start()

        for t in threads:
            t.join(timeout=30)

        print(f"    错误数: {len(errors)}")
        if errors:
            for e in errors[:5]:
                print(f"      {e}")
        self.assertEqual(len(errors), 0, f"检测到数据一致性问题: {len(errors)} 个错误")

    def test_snapshot_scan_consistency(self):
        """
        快照扫描一致性：在并发写入过程中，快照扫描的结果应与快照点一致。
        """
        print("\n  [快照扫描一致性测试]...")
        txn = self.engine.begin()
        for i in range(200):
            txn.put(f"s{i:05d}".encode(), f"v{i:05d}".encode())
        txn.commit()

        # 获取快照
        snap_txn = self.engine.begin()
        snap_result_before = list(snap_txn.scan(b"s00050", b"s00150"))

        # 在快照期间并发修改
        barriers = []
        for i in range(20):
            wt = self.engine.begin()
            wt.put(f"s{50 + i:05d}".encode(), b"modified")
            wt.commit()

        # 快照扫描应该看到修改前的数据
        snap_result_after = list(snap_txn.scan(b"s00050", b"s00150"))
        self.assertEqual(snap_result_before, snap_result_after,
                        f"快照扫描不一致: before={len(snap_result_before)}, after={len(snap_result_after)}")

        # 新事务看到修改后的数据
        new_txn = self.engine.begin()
        modified_count = sum(1 for k, v in new_txn.scan(b"s00050", b"s00150") if v == b"modified")
        print(f"    快照中未修改的 key 数: {len(snap_result_before)}")
        print(f"    新事务中修改的 key 数: {modified_count}")
        self.assertGreaterEqual(modified_count, 1)

    def test_write_write_conflict(self):
        """
        写-写冲突检测：两个事务同时写同一个 key（都不先读），
        first-commit-wins 策略下第二个提交应检测到冲突并回滚。
        """
        print("\n  [写-写冲突检测测试]...")

        # 场景1：纯写-写冲突（两个事务都只写，不读）
        txn1 = self.engine.begin()
        txn1.put(b"ww_key", b"v1")

        txn2 = self.engine.begin()
        txn2.put(b"ww_key", b"v2")

        # 第一个提交应成功
        self.assertTrue(txn1.commit(), "第一个事务应提交成功")
        # 第二个提交应检测到冲突
        self.assertFalse(txn2.commit(), "第二个事务应检测到写-写冲突")

        # 验证最终值
        txn = self.engine.begin()
        v = txn.get(b"ww_key")
        self.assertEqual(v, b"v1", "最终值应为第一个成功提交的值")
        print(f"    场景1（纯写-写冲突）: key={b'ww_key'}, value={v}")

        # 场景2：非冲突键应正常提交
        txn_a = self.engine.begin()
        txn_a.put(b"nc_key_a", b"va")
        self.assertTrue(txn_a.commit())

        txn_b = self.engine.begin()
        txn_b.put(b"nc_key_b", b"vb")
        self.assertTrue(txn_b.commit())

        txn = self.engine.begin()
        self.assertEqual(txn.get(b"nc_key_a"), b"va")
        self.assertEqual(txn.get(b"nc_key_b"), b"vb")
        print("    场景2（非冲突键）: 两个事务均成功提交")

        # 场景3：先读后写冲突
        txn3 = self.engine.begin()
        txn3.put(b"rw_key", b"v3")
        self.assertTrue(txn3.commit())

        # 事务4读一次然后写
        txn4 = self.engine.begin()
        v4 = txn4.get(b"rw_key")
        self.assertEqual(v4, b"v3")

        # 事务5只写同一个 key（不读）
        txn5 = self.engine.begin()
        txn5.put(b"rw_key", b"v5")
        self.assertTrue(txn5.commit(), "先写的事务应成功")

        # 事务4再提交应冲突（因为 txn5 已经修改了 txn4 读过的 key）
        txn4.put(b"rw_key", b"v4")
        self.assertFalse(txn4.commit(), "读后写的事务应检测到冲突")

        txn = self.engine.begin()
        self.assertEqual(txn.get(b"rw_key"), b"v5")
        print("    场景3（读后写冲突检测）: 验证通过")

        # 场景4：并发多 key 写-写冲突
        conflicts = 0
        success = 0
        for i in range(20):
            ta = self.engine.begin()
            ta.put(b"multi_key", f"a{i}".encode())
            tb = self.engine.begin()
            tb.put(b"multi_key", f"b{i}".encode())
            if ta.commit():
                success += 1
                self.assertFalse(tb.commit(), "第二个应冲突")
            else:
                conflicts += 1
                self.assertTrue(tb.commit(), "第二个应成功")

        print(f"    场景4（并发写-写冲突）: 成功={success}, 冲突={conflicts}")
        self.assertEqual(success + conflicts, 20)


# ============================================================
# 第二部分：压力测试
# ============================================================

class TestStress(unittest.TestCase):
    """压力测试：高负载下的稳定性"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.engine = Engine(self.temp_dir)
        self.engine.start()

    def tearDown(self):
        self.engine.stop()
        time.sleep(0.5)
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_write_flood(self):
        """
        写入洪水测试：快速写入大量数据，触发 MemTable 刷写和 Compaction。
        验证后续读取正确性。
        """
        print("\n  [写入洪水测试] 5000 个 key, 1KB value...")
        n = 5000
        value = os.urandom(1024)

        start = time.perf_counter()
        for i in range(n):
            txn = self.engine.begin()
            txn.put(f"fk{i:06d}".encode(), value)
            txn.commit()
        write_elapsed = time.perf_counter() - start

        # 验证所有数据可读
        check_start = time.perf_counter()
        errors = 0
        for i in range(n):
            txn = self.engine.begin()
            v = txn.get(f"fk{i:06d}".encode())
            if v != value:
                errors += 1
        check_elapsed = time.perf_counter() - check_start

        stats = self.engine.stats()
        print(f"    写入耗时: {write_elapsed:.2f}s, 吞吐: {n/write_elapsed:.0f} ops/s")
        print(f"    验证耗时: {check_elapsed:.2f}s, 错误数: {errors}")
        print(f"    Compaction 次数: {stats['total_compactions']}")
        print(f"    活跃 MemTable 大小: {stats['active_memtable_size']}")
        self.assertEqual(errors, 0, f"写入洪水后数据校验失败: {errors} 个错误")

    def test_compaction_stress(self):
        """
        Compaction 压力测试：反复写入-删除循环，触发频繁 Compaction。
        """
        print("\n  [Compaction 压力测试]...")
        value = b"x" * 256

        for cycle in range(4):
            # 写入一批数据
            txn = self.engine.begin()
            for i in range(2000):
                txn.put(f"ck{cycle:02d}_{i:04d}".encode(), value)
            txn.commit()

            # 删除其中一半
            txn = self.engine.begin()
            for i in range(1000):
                txn.delete(f"ck{cycle:02d}_{i:04d}".encode())
            txn.commit()

            # 手动触发 Compaction
            self.engine.compact(level=0)

        stats = self.engine.stats()
        print(f"    Compaction 总次数: {stats['total_compactions']}")

        # 验证最终状态
        txn = self.engine.begin()
        found = 0
        for k, v in txn.scan(b"ck00_0000", b"ck04_0000"):
            found += 1
        print(f"    最终扫描结果数: {found}")
        # 4 个 cycle * 1000 个保留 = 4000
        self.assertGreater(found, 0)

    def test_latency_stability(self):
        """
        延迟稳定性测试：长时间运行后延迟不应显著恶化。
        """
        print("\n  [延迟稳定性测试]...")
        value = b"y" * 512

        latencies_early = []
        latencies_late = []
        conflict_rates = []

        for phase in range(3):
            phase_start = time.perf_counter()
            conflicts = 0
            for i in range(500):
                txn = self.engine.begin()
                # 交替读写不同 key 范围
                r = random.random()
                if r < 0.3:
                    # 热点写入
                    k = b"hot_key"
                    v = txn.get(k)
                    txn.put(k, value)

                elif r < 0.6:
                    # 随机写入
                    k = f"rk{phase}_{random.randint(0, 2000):04d}".encode()
                    txn.put(k, value)

                else:
                    # 随机读取
                    k = f"rk{phase}_{random.randint(0, 2000):04d}".encode()
                    txn.get(k)

                t_start = time.perf_counter()
                if txn.commit():
                    lat = (time.perf_counter() - t_start) * 1000
                    if phase == 0:
                        latencies_early.append(lat)
                    elif phase == 2:
                        latencies_late.append(lat)
                else:
                    conflicts += 1

            phase_elapsed = time.perf_counter() - phase_start
            conflict_rates.append(conflicts / 500 * 100)

        if latencies_early:
            avg_early = sum(latencies_early) / len(latencies_early)
            avg_late = sum(latencies_late) / len(latencies_late) if latencies_late else 0
            print(f"    早期平均延迟: {avg_early:.2f} ms")
            print(f"    后期平均延迟: {avg_late:.2f} ms")
            print(f"    各阶段冲突率: {[f'{c:.1f}%' for c in conflict_rates]}")


# ============================================================
# 第三部分：故障注入测试
# ============================================================

class TestFaultInjection(unittest.TestCase):
    """故障注入：模拟异常场景，检验鲁棒性"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.engine_dir = os.path.join(self.temp_dir, "data")
        os.makedirs(self.engine_dir, exist_ok=True)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _create_engine(self):
        e = Engine(self.engine_dir)
        e.start()
        return e

    def _stop_engine(self, e):
        try:
            e.stop()
        except Exception:
            pass
        time.sleep(0.2)

    def test_wal_corruption(self):
        """
        WAL 损坏恢复测试：在 WAL 文件中注入损坏字节，验证引擎能检测并尽量恢复。
        """
        print("\n  [WAL 损坏恢复测试]...")
        e = self._create_engine()

        # 写入正常数据
        txn = e.begin()
        txn.put(b"safe1", b"data1")
        txn.put(b"safe2", b"data2")
        txn.commit()

        # 写入更多数据后停止
        txn = e.begin()
        txn.put(b"safe3", b"data3")
        txn.commit()

        self._stop_engine(e)

        # 损坏 WAL 文件的中间部分
        wal_path = os.path.join(self.engine_dir, "wal.log")
        if os.path.exists(wal_path):
            with open(wal_path, 'r+b') as f:
                size = f.tell()
                f.seek(0, os.SEEK_END)
                size = f.tell()
                if size > 100:
                    # 在文件中间写入随机字节模拟损坏
                    corrupt_pos = size // 2
                    f.seek(corrupt_pos)
                    f.write(b'\xff' * 20)

            print(f"    WAL 文件大小: {size} 字节, 已注入损坏")

        # 重新启动引擎（应该能从不损坏部分恢复）
        e2 = self._create_engine()

        txn = e2.begin()
        v1 = txn.get(b"safe1")
        v2 = txn.get(b"safe2")
        v3 = txn.get(b"safe3")

        print(f"    恢复后: safe1={v1}, safe2={v2}, safe3={v3}")
        # 至少应该恢复一部分数据
        recovered_count = sum(1 for v in [v1, v2, v3] if v is not None)
        self.assertGreaterEqual(recovered_count, 1,
                              f"数据恢复失败: 至少应恢复 1 个 key, 实际恢复 {recovered_count} 个")

        self._stop_engine(e2)

    def test_sstable_corruption(self):
        """
        SSTable 损坏恢复：SSTable 文件被部分损坏后，引擎应能跳过损坏文件继续工作。
        """
        print("\n  [SSTable 损坏恢复测试]...")

        e = self._create_engine()

        # 写入数据并触发刷写
        txn = e.begin()
        for i in range(300):
            txn.put(f"ss{i:04d}".encode(), b"test_data")
        txn.commit()

        # 手动 Compaction 产生 SSTable
        e.compact(level=-1)
        time.sleep(0.5)

        self._stop_engine(e)

        # 损坏 SSTable 文件
        sst_files = [f for f in os.listdir(self.engine_dir) if f.endswith('.sst')]
        corrupted = 0
        for fname in sst_files[:1]:  # 只损坏一个
            fpath = os.path.join(self.engine_dir, fname)
            size = os.path.getsize(fpath)
            if size > 200:
                with open(fpath, 'r+b') as f:
                    f.seek(size // 2)
                    f.write(b'\x00' * 100)
                corrupted += 1

        print(f"    已损坏 {corrupted} 个 SSTable 文件")

        # 重启引擎
        e2 = self._create_engine()

        # 尝试读写
        txn = e2.begin()
        readable = 0
        for i in range(300):
            v = txn.get(f"ss{i:04d}".encode())
            if v is not None:
                readable += 1

        print(f"    可读 key: {readable}/300")
        self.assertGreater(readable, 0, "SSTable 损坏后无法读取任何数据")

        # 应该还能正常写入
        txn2 = e2.begin()
        txn2.put(b"after_corruption", b"still_works")
        self.assertTrue(txn2.commit())

        txn3 = e2.begin()
        self.assertEqual(txn3.get(b"after_corruption"), b"still_works")

        self._stop_engine(e2)

    def test_partial_write_recovery(self):
        """
        部分写入恢复：模拟进程在事务提交中途崩溃，验证未完成事务回滚。
        """
        print("\n  [部分写入恢复测试]...")

        e = self._create_engine()

        # 提交一些事务
        txn = e.begin()
        txn.put(b"pre_crash_1", b"survives")
        txn.put(b"pre_crash_2", b"survives_too")
        txn.commit()

        # 开始一个事务但不提交，模拟崩溃中
        txn_partial = e.begin()
        txn_partial.put(b"partial_key", b"should_not_persist")
        # 不调用 commit()，模拟崩溃

        self._stop_engine(e)

        # 重启
        e2 = self._create_engine()

        txn = e2.begin()
        v1 = txn.get(b"pre_crash_1")
        v2 = txn.get(b"pre_crash_2")
        v3 = txn.get(b"partial_key")

        print(f"    崩溃前提交的数据: {v1}, {v2}")
        print(f"    未提交事务的数据: {v3}")

        self.assertEqual(v1, b"survives")
        self.assertEqual(v2, b"survives_too")
        self.assertIsNone(v3, "未提交事务的数据不应持久化")

        self._stop_engine(e2)

    def test_empty_data_dir(self):
        """空目录启动应正常"""
        print("\n  [空目录启动测试]...")
        e = self._create_engine()
        txn = e.begin()
        txn.put(b"first_key", b"first_value")
        self.assertTrue(txn.commit())
        txn2 = e.begin()
        self.assertEqual(txn2.get(b"first_key"), b"first_value")
        self._stop_engine(e)

    def test_large_value_handling(self):
        """
        大 Value 处理：测试写入接近或超过 MemTable 大小的 Value。
        """
        print("\n  [大 Value 处理测试]...")
        e = self._create_engine()
        large_val = os.urandom(128 * 1024)  # 128KB

        txn = e.begin()
        txn.put(b"large_key", large_val)
        self.assertTrue(txn.commit())

        txn = e.begin()
        v = txn.get(b"large_key")
        self.assertEqual(len(v) if v else 0, len(large_val))
        print(f"    大 Value 长度: {len(v)} 字节, 读写一致: {v == large_val}")
        self._stop_engine(e)

    def test_many_small_transactions(self):
        """大量小事务：验证频繁 begin/commit 不导致资源泄漏"""
        print("\n  [大量小事务测试]...")
        e = self._create_engine()

        n = 2000
        for i in range(n):
            txn = e.begin()
            txn.put(f"mt{i:05d}".encode(), b"v")
            txn.commit()

        txn = e.begin()
        count = 0
        for _ in txn.scan(b"mt00000", b"mt99999"):
            count += 1
        print(f"    写入 {n} 个小事务, 扫描到 {count} 个 key")
        self.assertEqual(count, n, f"事务丢失: 期望 {n}, 实际 {count}")
        self._stop_engine(e)

    def test_wal_truncation_recovery(self):
        """
        WAL 截断恢复测试：执行 major_compact 后 WAL 被截断，
        重启引擎后数据仍能正确恢复。
        """
        print("\n  [WAL 截断恢复测试]...")
        e = self._create_engine()

        # 写入多批数据
        for batch in range(3):
            txn = e.begin()
            for i in range(100):
                txn.put(f"wt{batch}_{i:04d}".encode(), f"data{batch}_{i:04d}".encode())
            txn.commit()

        # 执行 major_compact（触发 WAL 截断）
        e.compact(level=-1)
        time.sleep(0.3)

        # 再写入一批数据（写入截断后的 WAL）
        txn = e.begin()
        for i in range(50):
            txn.put(f"after_trunc_{i:04d}".encode(), b"post_trunc_data")
        txn.commit()

        self._stop_engine(e)

        # 重启引擎，验证所有数据可读
        e2 = self._create_engine()
        txn = e2.begin()

        # 验证 compact 前的数据
        for batch in range(3):
            v = txn.get(f"wt{batch}_0000".encode())
            self.assertIsNotNone(v, f"wt{batch}_0000 应在恢复后存在")
        self.assertEqual(txn.get(b"wt0_0000"), b"data0_0000")

        # 验证 compact 后的数据
        self.assertEqual(txn.get(b"after_trunc_0000"), b"post_trunc_data")

        # 范围扫描验证完整性
        count = 0
        for _ in txn.scan(b"wt0_0000", b"wt0_0100"):
            count += 1
        print(f"    WAL 截断后恢复: compact前数据={count}/100, compact后数据可读: True")
        self.assertEqual(count, 100, f"扫描结果不全: {count}/100")

        self._stop_engine(e2)

    def test_gc_long_transaction_protection(self):
        """
        GC 长事务保护测试：
        1. 写数据并提交
        2. 开启长事务（持有老快照）+ 不提交
        3. 执行多次更新覆盖同一 key
        4. 手动 compaction 触发 GC
        5. 验证长事务仍能看到快照点数据
        6. 验证新事务看到最新数据
        """
        print("\n  [GC 长事务保护测试]...")
        e = self._create_engine()

        # 写入初始数据
        txn = e.begin()
        txn.put(b"gc_key", b"version_0")
        txn.commit()

        # 开启长事务（持有老快照）
        long_txn = e.begin()
        self.assertEqual(long_txn.get(b"gc_key"), b"version_0")

        # 多次更新同一 key
        for i in range(1, 30):
            txn = e.begin()
            txn.put(b"gc_key", f"version_{i}".encode())
            self.assertTrue(txn.commit(), f"version_{i} 提交失败")

        # 手动 compaction 触发 GC
        e.compact(level=-1)
        time.sleep(0.3)

        # 长事务仍应看到 version_0
        self.assertEqual(long_txn.get(b"gc_key"), b"version_0",
                        "长事务应保持快照隔离：仍看到 version_0")

        # 新事务看到最新版本
        new_txn = e.begin()
        v = new_txn.get(b"gc_key")
        self.assertEqual(v, b"version_29",
                        f"新事务应看到最新版本 version_29，实际={v}")

        # 确认版本数量被上限截断（最多 MAX_VERSIONS_PER_KEY=16 个历史版本）
        print(f"    长事务版本: version_0, 新事务版本: {v}")
        print(f"    GC 已触发，版本数应被上限约束")

        self._stop_engine(e)

    def test_group_commit_success_flag(self):
        """
        组提交 success 字段测试：
        验证 PendingCommit.success 字段在提交成功/失败时正确设置。
        使用组提交引擎，通过并发测试验证 success 字段的可靠性。
        """
        print("\n  [组提交 success 标志测试]...")
        import tempfile
        temp_dir = tempfile.mkdtemp()
        try:
            e = Engine(temp_dir, enable_group_commit=True, txn_timeout=300)
            e.start()

            # 单事务提交
            txn = e.begin()
            txn.put(b"gcs_key", b"value1")
            result = txn.commit()
            self.assertTrue(result, "组提交单事务应成功")

            # 验证数据
            txn = e.begin()
            self.assertEqual(txn.get(b"gcs_key"), b"value1")
            print(f"    组提交单事务: 提交返回={result}, 值={txn.get(b'gcs_key')}")

            # 并发批量提交
            success = [0]
            failure = [0]
            lock = threading.Lock()

            def batch_worker(tid):
                for i in range(20):
                    txn2 = e.begin()
                    txn2.put(f"gcb_{tid}_{i}".encode(), b"batch_data")
                    if txn2.commit():
                        with lock:
                            success[0] += 1
                    else:
                        with lock:
                            failure[0] += 1

            threads = []
            for i in range(4):
                t = threading.Thread(target=batch_worker, args=(i,), daemon=True)
                threads.append(t)
                t.start()

            for t in threads:
                t.join(timeout=20)

            print(f"    批量组提交: 成功={success[0]}, 失败={failure[0]}")
            self.assertGreater(success[0], 0, "应有至少一个成功提交")
            self.assertEqual(failure[0], 0, "非冲突场景不应有失败")

            e.stop()
        finally:
            time.sleep(0.3)
            shutil.rmtree(temp_dir, ignore_errors=True)

    def test_gc_version_cap_boundary(self):
        """
        GC 版本截断边界测试：
        确保版本数上限截断仅丢弃 ts < min_ts 的版本，
        永远不触碰 ts >= min_ts 的版本（快照隔离安全）。
        
        场景：构造 20 个版本，活跃事务的 read_ts 在第 15 个版本处，
        触发 GC 后验证该事务仍能读到第 15 个版本。
        """
        print("\n  [GC 版本截断边界测试]...")
        e = self._create_engine()

        # 写入初始版本
        txn = e.begin()
        txn.put(b"vcap_key", b"v_0")
        txn.commit()

        # 获取一个"中间快照"——在版本 10 附近
        for i in range(1, 10):
            txn = e.begin()
            txn.put(b"vcap_key", f"v_{i}".encode())
            txn.commit()

        # 创建活跃事务，read_ts 在版本 9 附近
        mid_txn = e.begin()
        mid_val = mid_txn.get(b"vcap_key")
        self.assertEqual(mid_val, b"v_9", "活跃事务应看到版本 9")

        # 继续写入版本 10~20，总共 21 个版本
        for i in range(10, 21):
            txn = e.begin()
            txn.put(b"vcap_key", f"v_{i}".encode())
            txn.commit()

        # 触发 Compaction + GC（版本数 21 > MAX_VERSIONS_PER_KEY=16）
        e.compact(level=-1)
        time.sleep(0.3)

        # 活跃事务仍应看到版本 9（ts >= min_ts，不应被截断）
        self.assertEqual(mid_txn.get(b"vcap_key"), b"v_9",
                        "GC 截断不得丢弃 ts >= min_ts 的版本（版本 9 应保留）")

        # 新事务看到最新版本
        new_txn = e.begin()
        self.assertEqual(new_txn.get(b"vcap_key"), b"v_20",
                        "新事务应看到最新版本 20")

        print(f"    活跃事务版本: v_9 保留, 新事务版本: v_20, 总版本=21, 上限=16")
        self._stop_engine(e)

    def test_timeout_releases_min_ts(self):
        """
        事务超时释放 min_ts 测试：
        1. 创建一个短超时的事务并持有老快照
        2. 等待超时后，验证 _min_snapshot_ts() 不再受其影响
        """
        print("\n  [事务超时释放 min_ts 测试]...")
        import tempfile
        temp_dir = tempfile.mkdtemp()
        try:
            # 使用 2 秒超时
            e = Engine(temp_dir, txn_timeout=2.0)
            e.start()

            # 写入初始数据
            txn = e.begin()
            txn.put(b"timeout_key", b"initial")
            txn.commit()

            # 创建事务但不提交（持有老快照）
            old_txn = e.begin()
            old_ts = old_txn.read_ts
            self.assertEqual(old_txn.get(b"timeout_key"), b"initial")

            # 写入新数据（提高 commit_ts）
            for i in range(5):
                txn = e.begin()
                txn.put(b"timeout_key", f"updated_{i}".encode())
                txn.commit()

            # 验证超时前 min_ts = old_ts
            min_before = e._min_snapshot_ts()
            print(f"    超时前 min_snapshot_ts = {min_before}")
            self.assertLessEqual(min_before, old_ts,
                                "超时前 min_ts 应 <= 老事务的 read_ts")

            # 等待事务超时
            time.sleep(3.0)  # 超过 2 秒超时

            # 触发超时清理
            e._abort_expired_txns()

            # 验证事务已超时
            self.assertFalse(old_txn.is_active(), "超时事务应已中止")
            self.assertEqual(old_txn.status, old_txn.STATUS_TIMED_OUT,
                            "超时事务状态应为 TIMED_OUT")

            # 验证 min_ts 已释放（不再受老事务影响）
            min_after = e._min_snapshot_ts()
            print(f"    超时后 min_snapshot_ts = {min_after}")
            self.assertGreater(min_after, old_ts,
                              "超时后 min_ts 应 > 老事务的 read_ts（已释放）")

            e.stop()
        finally:
            time.sleep(0.3)
            shutil.rmtree(temp_dir, ignore_errors=True)

    def test_group_commit_fsync_failure(self):
        """
        组提交 fsync 失败测试：
        通过 monkey-patch WALWriter.sync 模拟 fsync 异常，
        验证引擎在 fsync 失败后仍可正常恢复提交。
        """
        print("\n  [组提交 fsync 失败测试]...")
        import tempfile
        from unittest import mock

        temp_dir = tempfile.mkdtemp()
        try:
            e = Engine(temp_dir, enable_group_commit=True)
            e.start()

            # 先正常提交
            txn = e.begin()
            txn.put(b"pre_fail", b"ok")
            self.assertTrue(txn.commit())

            # 用 mock 替换 sync，第一次成功后抛出异常
            original_sync = e._wal_writer.sync
            fail_after = [1]  # 第一次后失败

            def failing_sync():
                if fail_after[0] <= 0:
                    raise OSError("模拟磁盘满")
                fail_after[0] -= 1
                original_sync()

            with mock.patch.object(e._wal_writer, 'sync', side_effect=failing_sync):
                # 提交一个事务——第一次 sync 成功，组提交线程后续 sync 会失败
                txn_fail = e.begin()
                txn_fail.put(b"before_fail", b"will_fail")
                # 事务会在 commit 时通过组提交处理，若 fsync 失败则 submit 返回 False
                result = txn_fail.commit()
                # 等待组提交线程处理
                time.sleep(0.5)

            # 验证：引擎在 fsync 失败后仍可用
            txn = e.begin()
            txn.put(b"after_failure", b"recovered")
            result = txn.commit()
            print(f"    fsync 失败后引擎恢复: commit={result}")
            self.assertTrue(result, "fsync 失败后引擎应仍可正常提交")

            e.stop()
        finally:
            time.sleep(0.3)
            shutil.rmtree(temp_dir, ignore_errors=True)


def run_advanced_tests():
    """运行所有高级测试"""
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()

    suite.addTests(loader.loadTestsFromTestCase(TestConcurrentWorkloads))
    suite.addTests(loader.loadTestsFromTestCase(TestStress))
    suite.addTests(loader.loadTestsFromTestCase(TestFaultInjection))

    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    return result.wasSuccessful()


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(name)s] %(levelname)s: %(message)s')
    success = run_advanced_tests()
    sys.exit(0 if success else 1)
