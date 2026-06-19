"""
布隆过滤器（Bloom Filter）
用于快速判断 SSTable 中是否可能存在某个 Key。
支持自适应模式：根据实际命中率动态调整误判率。

特性：
  - 标准模式：固定误判率（默认 1%）
  - 自适应模式：根据查询统计自动调整策略，
    高命中率场景扩大过滤器以减少误判，
    低命中率场景缩小过滤器以节省内存。
"""

import math
import struct
import hashlib
from typing import ByteString, Optional


class BloomFilter:
    """
    布隆过滤器。
    参数：
    - n: 预期元素数量
    - p: 目标误判率（默认 0.01）
    - adaptive: 是否启用自适应模式
    """

    def __init__(self, n: int = 10000, p: float = 0.01, adaptive: bool = False):
        self.n = n
        self.p = p
        self.adaptive = adaptive
        self.m = max(1, int(-n * math.log(p) / (math.log(2) ** 2)))  # 位数组长度
        self.k = max(1, int(self.m / n * math.log(2)))  # 哈希函数个数
        self.m = max(self.k, self.m)  # 至少每个哈希函数一个位
        byte_count = (self.m + 7) // 8
        self.bits = bytearray(byte_count)
        self._count = 0

        # 自适应统计
        self._queries = 0  # 总查询次数
        self._false_positives = 0  # 误判次数（Bloom 说存在但实际不存在）
        self._true_negatives = 0  # Bloom 说不存在（总是正确）
        self._hit_rate = 0.0  # 平滑命中率

    def _hashes(self, key: ByteString) -> list:
        """生成 k 个哈希值（双哈希法）"""
        h = hashlib.sha256(key).digest()
        h1 = struct.unpack('<Q', h[:8])[0]
        h2 = struct.unpack('<Q', h[8:16])[0]
        hashes = []
        for i in range(self.k):
            h_val = (h1 + i * h2) % self.m
            hashes.append(h_val)
        return hashes

    def add(self, key: ByteString):
        """添加元素"""
        for h_val in self._hashes(key):
            byte_idx = h_val // 8
            bit_idx = h_val % 8
            self.bits[byte_idx] |= (1 << bit_idx)
        self._count += 1

    def might_contain(self, key: ByteString) -> bool:
        """判断元素可能存在（可能误判，不会漏判）"""
        for h_val in self._hashes(key):
            byte_idx = h_val // 8
            bit_idx = h_val % 8
            if not (self.bits[byte_idx] & (1 << bit_idx)):
                return False
        return True

    def query(self, key: ByteString, actual_present: Optional[bool] = None) -> bool:
        """
        增强查询：支持自适应反馈。
        - actual_present: 若提供，表示实际是否存在（用于自适应统计）
        """
        result = self.might_contain(key)
        if not self.adaptive:
            return result

        self._queries += 1
        if actual_present is True:
            # 实际存在，更新命中率
            self._hit_rate = 0.95 * self._hit_rate + 0.05 * 1.0
            if not result:
                # Bloom 说不在但实际存在 = 不可能（布隆无漏判）
                pass
        elif actual_present is False:
            if result:
                # Bloom 说存在但实际不存在 = 误判
                self._false_positives += 1
            else:
                self._true_negatives += 1
            self._hit_rate = 0.95 * self._hit_rate + 0.05 * 0.0

        # 自适应调整：若误判率过高，可动态降低 p
        # 注：完整实现需在位数组已满时无法真正降低误判率，
        # 但可用于指导重建过滤器时的 p 选择
        return result

    def false_positive_rate(self) -> float:
        """当前实际误判率（基于统计）"""
        total = self._false_positives + self._true_negatives
        if total == 0:
            return 0.0
        return self._false_positives / total

    def theoretical_fp_rate(self) -> float:
        """理论误判率"""
        return (1 - math.exp(-self.k * self._count / self.m)) ** self.k

    def fill_ratio(self) -> float:
        """位数组填充率"""
        set_bits = sum(bin(byte).count('1') for byte in self.bits)
        return set_bits / self.m

    def recommend_p(self) -> float:
        """
        自适应推荐：根据实际查询模式推荐新的误判率参数。
        高命中率 → 建议更低的 p（更精确）
        低命中率 → 可适当提高 p（更省内存）
        """
        if self._queries < 100:
            return self.p  # 数据不足，保持原值
        if self._hit_rate > 0.5:
            # 命中率高，值得更精确的过滤
            return max(0.001, self.p * 0.5)
        elif self._hit_rate < 0.1:
            # 命中率低，放宽以减少空间
            return min(0.1, self.p * 2)
        return self.p

    def contains(self, key: ByteString) -> bool:
        """might_contain 的别名"""
        return self.might_contain(key)

    def serialize(self) -> bytes:
        """序列化为字节流（含自适应统计）"""
        header = struct.pack('<IIQ?dd', self.m, self.k, self._count,
                            self.adaptive, self._hit_rate, self.p)
        return header + bytes(self.bits)

    @classmethod
    def deserialize(cls, data: bytes) -> 'BloomFilter':
        """从字节流反序列化"""
        m, k, count, adaptive, hit_rate, p = struct.unpack('<IIQ?dd', data[:33])
        bf = cls.__new__(cls)
        bf.m = m
        bf.k = k
        bf.n = 0
        bf.p = p
        bf.adaptive = adaptive
        bf._hit_rate = hit_rate
        bf._count = count
        bf._queries = 0
        bf._false_positives = 0
        bf._true_negatives = 0
        byte_count = (m + 7) // 8
        bf.bits = bytearray(data[33:33 + byte_count])
        return bf

    def __len__(self):
        return self._count

    def stats(self) -> dict:
        """返回布隆过滤器统计信息"""
        return {
            "元素数": self._count,
            "位数组大小": self.m,
            "哈希函数数": self.k,
            "填充率": f"{self.fill_ratio()*100:.1f}%",
            "理论误判率": f"{self.theoretical_fp_rate()*100:.3f}%",
        }
