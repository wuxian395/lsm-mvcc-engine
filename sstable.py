"""
SSTable (Sorted String Table) 磁盘存储格式。
层级化存储，支持 Key 二分查找和范围扫描。
支持前缀压缩以减少存储空间和 I/O。

后续可探索：集成 LZ4/Zstd 块压缩，进一步降低存储成本。

SSTable 文件格式：
+------------------+
| Header           |  固定长度 header，含魔数、版本、各块偏移、压缩标志
+------------------+
| min_key bytes    |  变长，header 中记录长度
+------------------+
| max_key bytes    |  变长，header 中记录长度
+------------------+
| Bloom Filter     |  序列化的 BloomFilter
+------------------+
| Index Block      |  [key_len:4][key][block_offset:8] 列表
+------------------+
| Data Block 0     |  前缀压缩格式（见下方）
+------------------+
| Data Block 1     |
+------------------+
| ...              |
+------------------+
| Footer (56B, V3) |  bloom_offset, bloom_size, index_offset, index_size, data_offset, data_size, keep_ts
+------------------+

前缀压缩数据条目格式：
  [shared_len:2B][suffix_len:2B][suffix][value_len:4B][value][timestamp:8B][is_delete:1B]
- shared_len: 与前一个 key 的公共前缀字节数
- suffix_len: 后缀字节数
- 若 shared_len=0 且 suffix_len=0，表示恢复已释放的 key（从完整 key 缓存还原）
"""

import struct
import os
import mmap
import bisect
import zlib
from typing import Optional, List, Tuple, Iterator, NamedTuple
from bloom_filter import BloomFilter

# 魔数 "SSTB"
SSTABLE_MAGIC = 0x53535442
SSTABLE_VERSION = 3  # V3: 支持 keep_ts (per-SSTable GC 水位)

# 数据块大小（约 4KB）
BLOCK_SIZE = 4096

# Header 格式（10 字段，48 字节）
SSTABLE_HEADER_FMT = '<IIIIIIIQQI'  # 魔数, 版本, 层级, 序列号, key数, min_key长度, max_key长度, bloom偏移, bloom大小, 校验和
SSTABLE_HEADER_SIZE = struct.calcsize(SSTABLE_HEADER_FMT)

# Footer 格式 (V3 及之后)
FOOTER_FMT = '<QQQQQQQ'  # bloom偏移, bloom大小, 索引偏移, 索引大小, 数据偏移, 数据大小, keep_ts
FOOTER_SIZE = struct.calcsize(FOOTER_FMT)  # 56

# V2 Footer 格式（向后兼容）
FOOTER_FMT_V2 = '<QQQQQQ'
FOOTER_SIZE_V2 = struct.calcsize(FOOTER_FMT_V2)  # 48

# 前缀压缩条目头部格式
COMPRESSED_ENTRY_HEAD_FMT = '<HHI'  # 共享前缀长度(2B), 后缀长度(2B), 值长度(4B)
# 后跟 [suffix][value][timestamp:8B][is_delete:1B]


class IndexEntry(NamedTuple):
    last_key: bytes
    block_offset: int  # 相对数据区起始的偏移


class SSTable:
    """SSTable 文件，表示磁盘上一个有序的 KV 数据文件。
    支持前缀压缩以减少存储开销。"""

    def __init__(self, filepath: str):
        self.filepath = filepath
        self._mmap = None
        self._file_size = 0
        self.min_key: bytes = b''
        self.max_key: bytes = b''
        self.key_count: int = 0
        self.level: int = 0
        self.seq_no: int = 0
        self.keep_ts: int = 0  # GC 水位：此 SSTable 创建时的 min_snapshot_ts
        self.bloom_offset: int = 0
        self.bloom_size: int = 0
        self.index_offset: int = 0
        self.index_size: int = 0
        self.data_offset: int = 0
        self.data_size: int = 0
        self._bloom: Optional[BloomFilter] = None
        self._index: List[IndexEntry] = []
        self._sstable_version: int = 0

    def open(self) -> bool:
        """打开已有 SSTable 文件，映射到内存。验证版本兼容性和 CRC32 校验和。"""
        if not os.path.exists(self.filepath):
            return False
        self._file_size = os.path.getsize(self.filepath)
        if self._file_size < SSTABLE_HEADER_SIZE + FOOTER_SIZE:
            return False

        with open(self.filepath, 'rb') as f:
            # 读取整个文件用于 CRC32 校验
            file_data = f.read()
            f.seek(0)

            header_data = file_data[:SSTABLE_HEADER_SIZE]
            (magic, version, level, seq_no, key_count,
             min_key_len, max_key_len,
             bloom_offset, bloom_size, checksum) = struct.unpack(SSTABLE_HEADER_FMT, header_data)

            if magic != SSTABLE_MAGIC:
                return False

            # 版本兼容性检查
            if version > SSTABLE_VERSION:
                # 不支持更高版本的 SSTable
                return False
            self._sstable_version = version

            self.level = level
            self.seq_no = seq_no
            self.key_count = key_count

            # 读取 min_key, max_key（header 之后紧跟着）
            extra_offset = SSTABLE_HEADER_SIZE
            if min_key_len > 0:
                self.min_key = file_data[extra_offset:extra_offset + min_key_len]
            extra_offset += min_key_len
            if max_key_len > 0:
                self.max_key = file_data[extra_offset:extra_offset + max_key_len]

            # 读取 footer（根据版本选择格式）
            if self._sstable_version >= 3:
                footer_data = file_data[-FOOTER_SIZE:]
                (self.bloom_offset, self.bloom_size,
                 self.index_offset, self.index_size,
                 self.data_offset, self.data_size,
                 self.keep_ts) = struct.unpack(FOOTER_FMT, footer_data)
            else:
                footer_data = file_data[-FOOTER_SIZE_V2:]
                (self.bloom_offset, self.bloom_size,
                 self.index_offset, self.index_size,
                 self.data_offset, self.data_size) = struct.unpack(FOOTER_FMT_V2, footer_data)
                self.keep_ts = 0

            # CRC32 校验：计算除 checksum 字段外的整个文件内容的 CRC32
            if checksum != 0:
                # 构造 checksum=0 的 header
                header_no_crc = struct.pack(
                    SSTABLE_HEADER_FMT,
                    magic, version, level, seq_no, key_count,
                    min_key_len, max_key_len,
                    bloom_offset, bloom_size, 0)
                # 计算 CRC：header(checksum=0) + 其余数据（不含 footer，版本感知）
                footer_size = FOOTER_SIZE if self._sstable_version >= 3 else FOOTER_SIZE_V2
                data_for_crc = header_no_crc + file_data[SSTABLE_HEADER_SIZE:-footer_size]
                computed_crc = zlib.crc32(data_for_crc) & 0xFFFFFFFF
                if computed_crc != checksum:
                    # 校验和不匹配，文件可能损坏
                    return False

        # mmap 文件
        with open(self.filepath, 'rb') as f:
            self._mmap = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)

        # 加载 Bloom Filter
        if self.bloom_size > 0:
            bf_data = self._mmap[self.bloom_offset:self.bloom_offset + self.bloom_size]
            self._bloom = BloomFilter.deserialize(bf_data)

        # 加载索引
        self._load_index()
        return True

    def _load_index(self):
        """从 mmap 加载索引块"""
        if self.index_size == 0:
            return
        data = self._mmap[self.index_offset:self.index_offset + self.index_size]
        offset = 0
        while offset + 4 <= len(data):
            key_len = struct.unpack('<I', data[offset:offset + 4])[0]
            offset += 4
            if offset + key_len + 8 > len(data):
                break
            key = data[offset:offset + key_len]
            offset += key_len
            block_offset = struct.unpack('<Q', data[offset:offset + 8])[0]
            offset += 8
            self._index.append(IndexEntry(key, block_offset))

    def might_contain(self, key: bytes) -> bool:
        if self._bloom is None:
            return True
        return self._bloom.might_contain(key)

    def get(self, key: bytes, read_ts: int) -> Tuple[Optional[bytes], bool]:
        """查找 key 在 read_ts 下的可见版本。返回 (value, is_deleted)。"""
        if self._mmap is None:
            return None, False

        if not self.might_contain(key):
            return None, False

        block_offset = self._find_block(key)
        if block_offset is None:
            return None, False

        return self._search_in_block(key, read_ts, block_offset)

    def _find_block(self, key: bytes) -> Optional[int]:
        """通过索引找到可能包含 key 的数据块（返回绝对偏移）"""
        if not self._index:
            return self.data_offset
        keys = [e.last_key for e in self._index]
        idx = bisect.bisect_left(keys, key)
        if idx >= len(self._index):
            return None
        return self.data_offset + self._index[idx].block_offset

    def _get_block_end(self, block_offset: int) -> int:
        """获取数据块的结束偏移（绝对偏移）"""
        for i, entry in enumerate(self._index):
            abs_off = self.data_offset + entry.block_offset
            if abs_off == block_offset:
                if i + 1 < len(self._index):
                    return self.data_offset + self._index[i + 1].block_offset
                break
        return self.data_offset + self.data_size

    def _read_compressed_entry(self, offset: int, end_offset: int, prev_key: bytes = b''):
        """
        读取一个前缀压缩的数据条目。
        返回 (new_offset, key, value, timestamp, is_deleted) 或 None。
        """
        if offset + 8 > end_offset:
            return None

        shared_len, suffix_len, value_len = struct.unpack(
            COMPRESSED_ENTRY_HEAD_FMT,
            self._mmap[offset:offset + 8])
        offset += 8

        if offset + suffix_len > end_offset:
            return None
        suffix = self._mmap[offset:offset + suffix_len]
        offset += suffix_len

        # 重构完整 key = prev_key[:shared_len] + suffix
        key = prev_key[:shared_len] + suffix if suffix else prev_key[:shared_len]

        if offset + value_len + 8 + 1 > end_offset:
            return None
        value = self._mmap[offset:offset + value_len] if value_len > 0 else b''
        offset += value_len
        timestamp = struct.unpack('<Q', self._mmap[offset:offset + 8])[0]
        offset += 8
        is_deleted = struct.unpack('<?', self._mmap[offset:offset + 1])[0]
        offset += 1

        return (offset, key, value, timestamp, is_deleted)

    def _search_in_block(self, key: bytes, read_ts: int,
                         block_offset: int) -> Tuple[Optional[bytes], bool]:
        """在数据块中搜索 key（支持前缀压缩）"""
        if self._mmap is None:
            return None, False

        end_offset = self._get_block_end(block_offset)
        offset = block_offset
        prev_key = b''
        best_val = None
        best_is_deleted = False
        best_ts = 0

        while offset + 8 <= end_offset and offset < len(self._mmap):
            result = self._read_compressed_entry(offset, end_offset, prev_key)
            if result is None:
                break
            offset, current_key, value, timestamp, is_deleted = result
            prev_key = current_key

            if current_key == key and timestamp <= read_ts and timestamp > best_ts:
                best_val = value
                best_is_deleted = is_deleted
                best_ts = timestamp
            elif current_key > key:
                break

        return best_val, best_is_deleted

    def scan(self, start_key: bytes, end_key: bytes, read_ts: int) -> Iterator[Tuple[bytes, bytes]]:
        """范围扫描 [start_key, end_key)（支持前缀压缩）"""
        if self._mmap is None:
            return

        block_offset = self._find_block(start_key)
        if block_offset is None:
            block_offset = self.data_offset

        seen = set()
        data_end = self.data_offset + self.data_size

        # 找到起始块在索引中的位置
        start_idx = 0
        for i, entry in enumerate(self._index):
            if self.data_offset + entry.block_offset == block_offset:
                start_idx = i
                break

        prev_key_across_blocks = b''

        for i in range(start_idx, len(self._index)):
            blk_start = self.data_offset + self._index[i].block_offset
            blk_end = self._get_block_end(blk_start)
            blk_end = min(blk_end, data_end)

            offset = blk_start
            prev_key = b''

            while offset + 8 <= blk_end and offset < data_end:
                result = self._read_compressed_entry(offset, blk_end, prev_key)
                if result is None:
                    break
                offset, current_key, value, timestamp, is_deleted = result
                prev_key = current_key

                if current_key >= end_key:
                    return

                if current_key >= start_key and current_key not in seen \
                        and timestamp <= read_ts and not is_deleted:
                    seen.add(current_key)
                    yield current_key, value

    def close(self):
        if self._mmap:
            self._mmap.close()
            self._mmap = None

    def __del__(self):
        self.close()

    @staticmethod
    def _compute_shared_prefix(a: bytes, b: bytes) -> int:
        """计算两个字节串的公共前缀长度"""
        limit = min(len(a), len(b))
        for i in range(limit):
            if a[i] != b[i]:
                return i
        return limit

    @staticmethod
    def build(filepath: str, entries: List[Tuple[bytes, List[Tuple[int, Optional[bytes], bool]]]],
              level: int = 0, seq_no: int = 0, bloom_p: float = 0.01,
              keep_ts: int = 0) -> 'SSTable':
        """
        从内存数据构建 SSTable 文件（支持前缀压缩）。
        entries: [(键, [(时间戳, 值, 是否删除), ...]), ...]
        按 key 排序，每个 key 的所有版本连续存储。
        bloom_p: 布隆过滤器误判率（默认 0.01，Compaction 时可根据历史命中率动态调整）
        keep_ts: GC 水位时间戳，记录此 SSTable 创建时的 min_snapshot_ts
        """
        if not entries:
            raise ValueError("无法构造空的 SSTable")

        entries.sort(key=lambda x: x[0])
        min_key = entries[0][0]
        max_key = entries[-1][0]
        bloom = BloomFilter(n=len(entries), p=bloom_p)

        # 构建数据块和索引（使用前缀压缩）
        data_blocks: List[bytearray] = []
        index_rel_offsets: List[Tuple[bytes, int]] = []
        current_block = bytearray()
        prev_key = b''

        for key, versions in entries:
            bloom.add(key)
            for timestamp, value, is_delete in versions:
                val_bytes = value if value else b''

                # 前缀压缩编码
                shared = SSTable._compute_shared_prefix(prev_key, key)
                suffix = key[shared:]

                entry_data = struct.pack(COMPRESSED_ENTRY_HEAD_FMT,
                                         shared, len(suffix), len(val_bytes))
                entry_data += suffix
                entry_data += val_bytes
                entry_data += struct.pack('<Q', timestamp)
                entry_data += struct.pack('<?', is_delete)

                if len(current_block) > 0 and len(current_block) + len(entry_data) > BLOCK_SIZE:
                    # 保存当前块
                    data_blocks.append(current_block)
                    current_block = bytearray()

                if len(current_block) == 0:
                    # 记录新块的相对偏移，使用完整 key 作为索引键
                    rel_offset = sum(len(b) for b in data_blocks)
                    index_rel_offsets.append((key, rel_offset))

                current_block.extend(entry_data)

            prev_key = key

        if len(current_block) > 0:
            data_blocks.append(current_block)

        # 序列化各组件
        bloom_data = bloom.serialize()
        bloom_size = len(bloom_data)

        # 索引（存储相对于数据区起始的偏移）
        index_buf = bytearray()

        for (last_key, rel_off), blk in zip(index_rel_offsets, data_blocks):
            index_buf.extend(struct.pack('<I', len(last_key)))
            index_buf.extend(last_key)
            index_buf.extend(struct.pack('<Q', rel_off))  # 相对数据区的偏移

        index_bytes = bytes(index_buf)
        index_size = len(index_bytes)

        # 各区域绝对偏移
        after_header = SSTABLE_HEADER_SIZE + len(min_key) + len(max_key)
        bloom_offset_abs = after_header
        index_offset_abs = bloom_offset_abs + bloom_size
        final_data_offset_abs = index_offset_abs + index_size

        # 数据区
        data_bytes = b''.join(bytes(b) for b in data_blocks)
        data_block_size = len(data_bytes)

        # 计算未压缩的理论大小（用于统计压缩率）
        uncompressed_size = sum(
            len(key) + (len(value) if value else 0) + 13  # key + value + 固定开销(4+4+4+1)
            for key, versions in entries
            for _, value, _ in versions
        )
        compression_ratio = data_block_size / max(uncompressed_size, 1) * 100

        # 写入文件（先写 checksum=0，计算 CRC32 后回填）
        with open(filepath, 'wb') as f:
            header_no_crc = struct.pack(SSTABLE_HEADER_FMT,
                                        SSTABLE_MAGIC, SSTABLE_VERSION, level, seq_no,
                                        len(entries), len(min_key), len(max_key),
                                        bloom_offset_abs, bloom_size, 0)
            f.write(header_no_crc)
            f.write(min_key)
            f.write(max_key)
            f.write(bloom_data)
            f.write(index_bytes)
            f.write(data_bytes)

            # 计算 CRC32：header(checksum=0) + 其余数据
            written_data = (header_no_crc + min_key + max_key +
                            bloom_data + index_bytes + data_bytes)
            checksum = zlib.crc32(written_data) & 0xFFFFFFFF

            # 回填正确的 checksum（header 中最后一个 I 字段，偏移 44 字节）
            f.seek(44)  # 7*4 + 2*8 = 28 + 16 = 44
            f.write(struct.pack('<I', checksum))

            # 回到文件末尾写 footer（含 keep_ts）
            f.seek(0, os.SEEK_END)
            footer = struct.pack(FOOTER_FMT,
                                 bloom_offset_abs, bloom_size,
                                 index_offset_abs, index_size,
                                 final_data_offset_abs, data_block_size,
                                 keep_ts)
            f.write(footer)

            f.flush()
            os.fsync(f.fileno())

        sst = SSTable(filepath)
        sst.open()
        return sst

    def key_range(self) -> Tuple[bytes, bytes]:
        return self.min_key, self.max_key

    def overlaps(self, other: 'SSTable') -> bool:
        return not (self.max_key < other.min_key or other.max_key < self.min_key)
