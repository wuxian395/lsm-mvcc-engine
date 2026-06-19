"""
LSM-Tree MVCC 事务型存储引擎 - 性能基准测试。
测试指标：
  - 随机写吞吐（ops/s）
  - 随机读吞吐（ops/s）
  - 事务提交延迟（p50, p95, p99）
  - 写放大
  - 冲突率影响
"""

import os
import sys
import shutil
import time
import random
import tempfile
import statistics
import threading
import argparse
import logging

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from engine import Engine


def generate_value(size: int = 1024) -> bytes:
    """生成指定大小的随机 value"""
    return os.urandom(size)


def generate_key(i: int) -> bytes:
    """生成 key"""
    return f"key{i:010d}".encode()


class Benchmark:
    def __init__(self, data_dir: str, key_count: int = 100000, value_size: int = 1024):
        self.data_dir = data_dir
        self.key_count = key_count
        self.value_size = value_size
        self.engine = None

    def setup(self):
        self.engine = Engine(self.data_dir)
        self.engine.start()

    def teardown(self):
        if self.engine:
            self.engine.stop()
            time.sleep(0.3)

    def benchmark_random_writes(self, count: int = 50000):
        """测试随机写吞吐"""
        print(f"\n{'='*60}")
        print(f"随机写测试: {count} ops, value {self.value_size}B")
        print(f"{'='*60}")

        start = time.perf_counter()
        for i in range(count):
            key = generate_key(random.randint(0, self.key_count * 10))
            value = generate_value(self.value_size)
            txn = self.engine.begin()
            txn.put(key, value)
            if not txn.commit():
                # 冲突重试（简单策略）
                txn2 = self.engine.begin()
                txn2.put(key, value)
                txn2.commit()
        elapsed = time.perf_counter() - start

        throughput = count / elapsed
        print(f"  耗时: {elapsed:.2f}s")
        print(f"  吞吐: {throughput:,.0f} ops/s")
        print(f"  延迟(avg): {elapsed/count*1000:.2f} ms")
        return throughput

    def benchmark_random_reads(self, count: int = 100000, hit_rate: float = 0.9):
        """测试随机读吞吐"""
        # 先填充数据
        print(f"\n{'='*60}")
        print(f"随机读测试: {count} ops, 命中率 {hit_rate*100:.0f}%")
        print(f"{'='*60}")

        prefill_count = int(self.key_count * hit_rate)
        print(f"  预填充 {prefill_count} 个 key...")
        for i in range(prefill_count):
            key = generate_key(i)
            value = generate_value(self.value_size)
            txn = self.engine.begin()
            txn.put(key, value)
            txn.commit()

        print(f"  开始读取测试...")
        start = time.perf_counter()
        hits = 0
        for _ in range(count):
            if random.random() < hit_rate:
                key = generate_key(random.randint(0, prefill_count - 1))
            else:
                key = generate_key(random.randint(prefill_count, self.key_count * 2))
            txn = self.engine.begin()
            val = txn.get(key)
            if val is not None:
                hits += 1
        elapsed = time.perf_counter() - start

        throughput = count / elapsed
        actual_hit_rate = hits / count
        print(f"  耗时: {elapsed:.2f}s")
        print(f"  吞吐: {throughput:,.0f} ops/s")
        print(f"  延迟(avg): {elapsed/count*1000*1000:.0f} us")
        print(f"  实际命中率: {actual_hit_rate*100:.1f}%")
        return throughput

    def benchmark_transaction_latency(self, count: int = 10000, conflict_rate: float = 0.1):
        """测试事务延迟"""
        print(f"\n{'='*60}")
        print(f"事务延迟测试: {count} txns, 冲突率 {conflict_rate*100:.0f}%")
        print(f"{'='*60}")

        # 预填充几个热点 key
        hotspot_keys = [generate_key(i) for i in range(10)]
        txn = self.engine.begin()
        for k in hotspot_keys:
            txn.put(k, generate_value(self.value_size))
        txn.commit()

        latencies = []
        conflicts = 0
        successes = 0

        for _ in range(count):
            txn = self.engine.begin()

            # 随机选择操作
            if random.random() < conflict_rate:
                # 高冲突操作：读写热点 key
                idx = random.randint(0, len(hotspot_keys) - 1)
                key = hotspot_keys[idx]
                txn.get(key)
                txn.put(key, generate_value(self.value_size))
            else:
                # 低冲突操作：读写随机 key
                key = generate_key(random.randint(0, self.key_count))
                txn.get(key)
                txn.put(key, generate_value(self.value_size))

            txn_start = time.perf_counter()
            if txn.commit():
                successes += 1
                latencies.append((time.perf_counter() - txn_start) * 1000)
            else:
                conflicts += 1

        if latencies:
            latencies.sort()
            p50 = latencies[len(latencies) // 2]
            p95_idx = int(len(latencies) * 0.95)
            p99_idx = int(len(latencies) * 0.99)
            p95 = latencies[min(p95_idx, len(latencies) - 1)]
            p99 = latencies[min(p99_idx, len(latencies) - 1)]
            avg_lat = statistics.mean(latencies)
            max_lat = max(latencies)

            print(f"  成功: {successes}, 冲突: {conflicts}")
            print(f"  实际冲突率: {conflicts/(successes+conflicts)*100:.1f}%")
            print(f"  延迟 avg: {avg_lat:.2f} ms")
            print(f"  延迟 p50: {p50:.2f} ms")
            print(f"  延迟 p95: {p95:.2f} ms")
            print(f"  延迟 p99: {p99:.2f} ms")
            print(f"  延迟 max: {max_lat:.2f} ms")

        return latencies

    def benchmark_bulk_write(self, count: int = 100000):
        """测试批量写入（使用单个大事务）"""
        print(f"\n{'='*60}")
        print(f"大事务写入测试: {count} 个 key 在一个事务中")
        print(f"{'='*60}")

        start = time.perf_counter()
        txn = self.engine.begin()
        for i in range(count):
            key = generate_key(i)
            value = generate_value(self.value_size)
            txn.put(key, value)
        commit_start = time.perf_counter()
        success = txn.commit()
        commit_elapsed = time.perf_counter() - commit_start
        total_elapsed = time.perf_counter() - start

        print(f"  提交成功: {success}")
        print(f"  总耗时: {total_elapsed:.2f}s")
        print(f"  提交耗时: {commit_elapsed*1000:.2f}ms")
        print(f"  写吞吐: {count/total_elapsed:,.0f} ops/s")

    def benchmark_scan(self, count: int = 1000):
        """测试范围扫描"""
        print(f"\n{'='*60}")
        print(f"范围扫描测试")
        print(f"{'='*60}")

        # 预填充
        txn = self.engine.begin()
        for i in range(10000):
            txn.put(generate_key(i), generate_value(64))
        txn.commit()

        scan_sizes = [10, 100, 1000]
        for size in scan_sizes:
            latencies = []
            for _ in range(100):
                start_key = generate_key(random.randint(0, 10000 - size))
                end_key = generate_key(random.randint(0, 10000 - size))
                # 确保 start < end
                if start_key > end_key:
                    start_key, end_key = end_key, start_key
                end_key_int = int(end_key[3:])
                end_key = generate_key(end_key_int + size)

                start = time.perf_counter()
                txn = self.engine.begin()
                results = list(txn.scan(start_key, end_key))
                elapsed = (time.perf_counter() - start) * 1000
                latencies.append((elapsed, len(results)))

            avg_lat = statistics.mean([l[0] for l in latencies])
            avg_count = statistics.mean([l[1] for l in latencies])
            print(f"  扫描 ~{size} 条: avg {avg_lat:.2f}ms, avg 返回 {avg_count:.0f} 条")

    def print_stats(self):
        """打印引擎统计"""
        stats = self.engine.stats()
        print(f"\n{'='*60}")
        print(f"引擎统计")
        print(f"{'='*60}")
        for k, v in stats.items():
            print(f"  {k}: {v}")


def main():
    parser = argparse.ArgumentParser(description='LSM-Tree 存储引擎性能基准测试')
    parser.add_argument('--key-count', type=int, default=100000,
                       help='Key 数量（默认: 100000）')
    parser.add_argument('--value-size', type=int, default=1024,
                       help='Value 大小（字节，默认: 1024）')
    parser.add_argument('--quick', action='store_true',
                       help='快速测试（减少测试数量）')
    args = parser.parse_args()

    if args.quick:
        write_count = 5000
        read_count = 10000
        txn_count = 2000
    else:
        write_count = 50000
        read_count = 100000
        txn_count = 10000

    temp_dir = tempfile.mkdtemp(prefix="lsm_bench_")
    bench = Benchmark(temp_dir, key_count=args.key_count, value_size=args.value_size)

    try:
        bench.setup()

        # 运行各项测试
        results = {}

        results['random_write'] = bench.benchmark_random_writes(write_count)

        bench.print_stats()

        results['random_read'] = bench.benchmark_random_reads(read_count)

        results['txn_latency'] = bench.benchmark_transaction_latency(txn_count)

        bench.benchmark_scan()

        bench.print_stats()

        return results

    finally:
        bench.teardown()
        shutil.rmtree(temp_dir, ignore_errors=True)


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(name)s] %(levelname)s: %(message)s')
    main()
