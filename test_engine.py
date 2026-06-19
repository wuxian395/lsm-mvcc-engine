"""
LSM-Tree MVCC 事务型存储引擎 - 单元测试与集成测试。
包含：
  - 基本 CRUD 测试
  - 事务 ACID 测试
  - 快照隔离测试
  - 冲突检测测试
  - 范围扫描测试
  - 崩溃恢复测试
  - 并发事务测试
"""

import os
import sys
import shutil
import time
import threading
import random
import tempfile
import unittest
import logging

# 添加父目录到路径
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from engine import Engine
from transaction import Transaction


class TestEngineBasic(unittest.TestCase):
    """基本功能测试"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.engine = Engine(self.temp_dir)
        self.engine.start()

    def tearDown(self):
        self.engine.stop()
        # 等待后台线程结束
        time.sleep(0.2)
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_put_and_get(self):
        """测试基本的写入和读取"""
        txn = self.engine.begin()
        txn.put(b"hello", b"world")
        self.assertTrue(txn.commit())

        txn = self.engine.begin()
        val = txn.get(b"hello")
        self.assertEqual(val, b"world")

        txn2 = self.engine.begin()
        val2 = txn2.get(b"hello")
        self.assertEqual(val2, b"world")

    def test_delete(self):
        """测试删除操作"""
        txn = self.engine.begin()
        txn.put(b"key1", b"value1")
        txn.commit()

        txn = self.engine.begin()
        txn.delete(b"key1")
        txn.commit()

        txn = self.engine.begin()
        val = txn.get(b"key1")
        self.assertIsNone(val)

    def test_read_nonexistent(self):
        """测试读取不存在的 key"""
        txn = self.engine.begin()
        val = txn.get(b"nonexistent")
        self.assertIsNone(val)

    def test_write_many_keys(self):
        """测试大量写入"""
        n = 1000
        txn = self.engine.begin()
        for i in range(n):
            txn.put(f"key{i:05d}".encode(), f"value{i:05d}".encode())
        self.assertTrue(txn.commit())

        txn = self.engine.begin()
        for i in range(n):
            val = txn.get(f"key{i:05d}".encode())
            self.assertEqual(val, f"value{i:05d}".encode())

    def test_overwrite(self):
        """测试覆盖写入"""
        txn = self.engine.begin()
        txn.put(b"key", b"v1")
        txn.commit()

        txn = self.engine.begin()
        txn.put(b"key", b"v2")
        txn.commit()

        txn = self.engine.begin()
        val = txn.get(b"key")
        self.assertEqual(val, b"v2")


class TestTransaction(unittest.TestCase):
    """事务测试"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.engine = Engine(self.temp_dir)
        self.engine.start()

    def tearDown(self):
        self.engine.stop()
        time.sleep(0.2)
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_commit_success(self):
        """测试事务成功提交"""
        txn = self.engine.begin()
        txn.put(b"key", b"value")
        self.assertTrue(txn.commit())

        txn = self.engine.begin()
        self.assertEqual(txn.get(b"key"), b"value")

    def test_rollback(self):
        """测试事务回滚"""
        txn = self.engine.begin()
        txn.put(b"key", b"value")
        txn.rollback()

        txn = self.engine.begin()
        self.assertIsNone(txn.get(b"key"))

    def test_read_own_writes(self):
        """测试事务内读取自己的写入"""
        txn = self.engine.begin()
        txn.put(b"key", b"value")
        val = txn.get(b"key")
        self.assertEqual(val, b"value")
        txn.commit()

    def test_delete_then_read_own(self):
        """测试事务内删除后读取"""
        txn = self.engine.begin()
        txn.put(b"key", b"value")
        txn.commit()

        txn = self.engine.begin()
        txn.delete(b"key")
        val = txn.get(b"key")
        self.assertIsNone(val)
        txn.commit()

    def test_multi_key_transaction(self):
        """测试多 key 事务的原子性"""
        keys = [f"k{i}".encode() for i in range(10)]
        txn = self.engine.begin()
        for i, k in enumerate(keys):
            txn.put(k, f"v{i}".encode())
        self.assertTrue(txn.commit())

        txn = self.engine.begin()
        for i, k in enumerate(keys):
            self.assertEqual(txn.get(k), f"v{i}".encode())

    def test_commit_idempotent(self):
        """测试重复提交"""
        txn = self.engine.begin()
        txn.put(b"key", b"value")
        txn.commit()
        self.assertFalse(txn.commit())  # 不应崩溃


class TestSnapshotIsolation(unittest.TestCase):
    """快照隔离测试"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.engine = Engine(self.temp_dir)
        self.engine.start()

    def tearDown(self):
        self.engine.stop()
        time.sleep(0.2)
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_snapshot_read(self):
        """测试快照读取：事务 A 看到的是开始时的数据"""
        # 初始化
        txn = self.engine.begin()
        txn.put(b"key", b"v1")
        txn.commit()

        # 事务 A 开始（快照点）
        txn_a = self.engine.begin()
        self.assertEqual(txn_a.get(b"key"), b"v1")

        # 事务 B 修改并提交
        txn_b = self.engine.begin()
        txn_b.put(b"key", b"v2")
        txn_b.commit()

        # 事务 A 应该仍然看到 v1（快照隔离）
        self.assertEqual(txn_a.get(b"key"), b"v1")

    def test_snapshot_not_see_concurrent_writes(self):
        """测试快照不应看到并发未提交的写入"""
        txn = self.engine.begin()
        txn.put(b"key", b"v1")
        txn.commit()

        txn_a = self.engine.begin()
        txn_b = self.engine.begin()

        txn_b.put(b"key", b"v2")
        # B 还未提交，A 应该看到 v1
        self.assertEqual(txn_a.get(b"key"), b"v1")

        txn_b.commit()
        # B 提交后，A 仍然看到 v1（快照在开始时就确定）
        self.assertEqual(txn_a.get(b"key"), b"v1")


class TestConflictDetection(unittest.TestCase):
    """冲突检测测试（first-commit-wins）"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.engine = Engine(self.temp_dir)
        self.engine.start()

    def tearDown(self):
        self.engine.stop()
        time.sleep(0.2)
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_write_write_conflict(self):
        """测试写-写冲突（两个事务修改同一个 key）"""
        txn = self.engine.begin()
        txn.put(b"balance", b"100")
        txn.commit()

        txn_a = self.engine.begin()
        txn_b = self.engine.begin()

        # A 读取余额
        self.assertEqual(txn_a.get(b"balance"), b"100")
        # A 修改
        txn_a.put(b"balance", b"90")

        # B 也读取并修改
        self.assertEqual(txn_b.get(b"balance"), b"100")
        txn_b.put(b"balance", b"80")

        # A 先提交
        self.assertTrue(txn_a.commit())

        # B 提交时应该检测到冲突（因为 B 读了 balance 且 A 修改了它）
        self.assertFalse(txn_b.commit())

    def test_read_only_no_conflict(self):
        """测试只读事务不会冲突"""
        txn = self.engine.begin()
        txn.put(b"key", b"value")
        txn.commit()

        txn_a = self.engine.begin()
        self.assertEqual(txn_a.get(b"key"), b"value")

        txn_b = self.engine.begin()
        txn_b.put(b"key", b"new_value")
        txn_b.commit()

        # A 是只读事务（没有写），不应该冲突
        self.assertTrue(txn_a.commit())


class TestRangeScan(unittest.TestCase):
    """范围扫描测试"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.engine = Engine(self.temp_dir)
        self.engine.start()

    def tearDown(self):
        self.engine.stop()
        time.sleep(0.2)
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_basic_scan(self):
        """测试基本范围扫描"""
        txn = self.engine.begin()
        for i in range(100):
            txn.put(f"key{i:05d}".encode(), f"value{i:05d}".encode())
        txn.commit()

        txn = self.engine.begin()
        results = list(txn.scan(b"key00010", b"key00020"))
        self.assertEqual(len(results), 10)
        for k, v in results:
            num = int(k[3:])
            self.assertEqual(v, f"value{num:05d}".encode())

    def test_empty_scan(self):
        """测试空范围扫描"""
        txn = self.engine.begin()
        results = list(txn.scan(b"aaa", b"bbb"))
        self.assertEqual(len(results), 0)

    def test_scan_with_deletes(self):
        """测试带删除操作的范围扫描"""
        txn = self.engine.begin()
        txn.put(b"a", b"1")
        txn.put(b"b", b"2")
        txn.put(b"c", b"3")
        txn.commit()

        txn = self.engine.begin()
        txn.delete(b"b")
        txn.commit()

        txn = self.engine.begin()
        results = list(txn.scan(b"a", b"d"))
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0], (b"a", b"1"))
        self.assertEqual(results[1], (b"c", b"3"))


class TestCrashRecovery(unittest.TestCase):
    """崩溃恢复测试"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_recover_from_wal(self):
        """测试从 WAL 恢复数据"""
        engine = Engine(self.temp_dir)
        engine.start()

        txn = engine.begin()
        txn.put(b"persist_key", b"persist_value")
        txn.put(b"another_key", b"another_value")
        txn.commit()

        engine.stop()
        time.sleep(0.2)

        # 重新创建引擎（模拟崩溃重启）
        engine2 = Engine(self.temp_dir)
        engine2.start()

        txn = engine2.begin()
        self.assertEqual(txn.get(b"persist_key"), b"persist_value")
        self.assertEqual(txn.get(b"another_key"), b"another_value")

        engine2.stop()

    def test_uncommitted_data_lost(self):
        """测试未提交数据在崩溃后丢失"""
        engine = Engine(self.temp_dir)
        engine.start()

        txn = engine.begin()
        txn.put(b"committed", b"yes")
        txn.commit()

        txn = engine.begin()
        txn.put(b"uncommitted", b"no")
        # 不提交，模拟崩溃

        engine.stop()
        time.sleep(0.2)

        engine2 = Engine(self.temp_dir)
        engine2.start()

        txn = engine2.begin()
        self.assertEqual(txn.get(b"committed"), b"yes")
        self.assertIsNone(txn.get(b"uncommitted"))

        engine2.stop()


class TestConcurrent(unittest.TestCase):
    """并发事务测试"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.engine = Engine(self.temp_dir)
        self.engine.start()

    def tearDown(self):
        self.engine.stop()
        time.sleep(0.2)
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_concurrent_reads(self):
        """测试并发读取"""
        txn = self.engine.begin()
        for i in range(100):
            txn.put(f"k{i}".encode(), f"v{i}".encode())
        txn.commit()

        errors = []
        threads = []

        def reader(thread_id):
            try:
                for _ in range(50):
                    txn = self.engine.begin()
                    for i in range(100):
                        val = txn.get(f"k{i}".encode())
                        if val != f"v{i}".encode():
                            errors.append(f"Thread {thread_id}: expected v{i}, got {val}")
            except Exception as e:
                errors.append(f"Thread {thread_id}: {e}")

        for i in range(4):
            t = threading.Thread(target=reader, args=(i,))
            threads.append(t)
            t.start()

        for t in threads:
            t.join()

        self.assertEqual(len(errors), 0, f"Errors: {errors}")

    def test_concurrent_transactions(self):
        """测试并发事务（计数器模式）"""
        txn = self.engine.begin()
        txn.put(b"counter", b"0")
        txn.commit()

        successes = 0
        failures = 0
        lock = threading.Lock()

        def incrementer(tid):
            nonlocal successes, failures
            success = False
            for _ in range(20):
                txn = self.engine.begin()
                val = int(txn.get(b"counter"))
                txn.put(b"counter", str(val + 1).encode())
                if txn.commit():
                    success = True
                    with lock:
                        successes += 1
                    return
                else:
                    with lock:
                        failures += 1
            if not success:
                with lock:
                    failures += 1

        threads = []
        for i in range(8):
            t = threading.Thread(target=incrementer, args=(i,))
            threads.append(t)
            t.start()

        for t in threads:
            t.join()

        # 验证计数器正确（成功次数 + 初始值 = 最终值）
        txn = self.engine.begin()
        final_val = int(txn.get(b"counter"))
        self.assertEqual(final_val, 1 + successes,
                        f"Counter mismatch: successes={successes}, failures={failures}, final={final_val}")


def run_tests():
    """运行所有测试"""
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()

    suite.addTests(loader.loadTestsFromTestCase(TestEngineBasic))
    suite.addTests(loader.loadTestsFromTestCase(TestTransaction))
    suite.addTests(loader.loadTestsFromTestCase(TestSnapshotIsolation))
    suite.addTests(loader.loadTestsFromTestCase(TestConflictDetection))
    suite.addTests(loader.loadTestsFromTestCase(TestRangeScan))
    suite.addTests(loader.loadTestsFromTestCase(TestCrashRecovery))
    suite.addTests(loader.loadTestsFromTestCase(TestConcurrent))

    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)

    return result.wasSuccessful()


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(name)s] %(levelname)s: %(message)s')
    success = run_tests()
    sys.exit(0 if success else 1)
