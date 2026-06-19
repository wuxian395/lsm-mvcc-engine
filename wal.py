"""
WAL (Write-Ahead Log) 模块。
所有事务的写操作先追加到 WAL，提交前 fsync。
恢复时重放日志重建 MemTable 和事务状态表。

WAL 记录格式：
[4B: type | 4B: txn_id | 8B: timestamp | 4B: key_len | key | 4B: value_len | value | 1B: is_delete | 4B: checksum]

type:
  1 = PUT
  2 = DELETE
  3 = COMMIT
  4 = ROLLBACK
  5 = BEGIN_TXN
"""

import struct
import os
import threading
import zlib
from typing import Optional, List, Tuple


WAL_PUT = 1
WAL_DELETE = 2
WAL_COMMIT = 3
WAL_ROLLBACK = 4
WAL_BEGIN = 5

WAL_MAGIC = 0x57414C01  # "WAL\01"
WAL_HEADER_FMT = '<IIII'  # 魔数, 版本, 页大小, 保留
WAL_RECORD_FMT = '<IIQI'  # 类型, 事务ID, 时间戳, key长度 (后跟 key, value长度, value, is_delete, 校验和)
WAL_RECORD_HEADER_SIZE = struct.calcsize(WAL_RECORD_FMT)  # 20 字节


class WALRecord:
    __slots__ = ('type', 'txn_id', 'timestamp', 'key', 'value', 'is_delete')

    def __init__(self, rec_type: int, txn_id: int, timestamp: int = 0,
                 key: bytes = b'', value: bytes = b'', is_delete: bool = False):
        self.type = rec_type
        self.txn_id = txn_id
        self.timestamp = timestamp
        self.key = key
        self.value = value
        self.is_delete = is_delete

    def serialize(self) -> bytes:
        key_len = len(self.key)
        value_len = len(self.value)
        header = struct.pack(WAL_RECORD_FMT, self.type, self.txn_id,
                            self.timestamp, key_len)
        body = self.key
        body += struct.pack('<I', value_len)
        body += self.value
        body += struct.pack('<?', self.is_delete)
        checksum = zlib.crc32(header + body) & 0xFFFFFFFF
        return header + body + struct.pack('<I', checksum)

    @classmethod
    def deserialize(cls, data: bytes) -> Optional['WALRecord']:
        if len(data) < WAL_RECORD_HEADER_SIZE:
            return None
        rec_type, txn_id, timestamp, key_len = struct.unpack(
            WAL_RECORD_FMT, data[:WAL_RECORD_HEADER_SIZE])
        offset = WAL_RECORD_HEADER_SIZE
        if offset + key_len > len(data):
            return None
        key = data[offset:offset + key_len]
        offset += key_len
        if offset + 4 > len(data):
            return None
        value_len = struct.unpack('<I', data[offset:offset + 4])[0]
        offset += 4
        if offset + value_len + 1 + 4 > len(data):
            return None
        value = data[offset:offset + value_len]
        offset += value_len
        is_delete = struct.unpack('<?', data[offset:offset + 1])[0]
        offset += 1
        stored_crc = struct.unpack('<I', data[offset:offset + 4])[0]
        # 验证校验和
        computed_crc = zlib.crc32(data[:offset]) & 0xFFFFFFFF
        if stored_crc != computed_crc:
            return None
        return cls(rec_type, txn_id, timestamp, key, value, is_delete)

    def __repr__(self):
        type_names = {1: 'PUT', 2: 'DELETE', 3: 'COMMIT', 4: 'ROLLBACK', 5: 'BEGIN'}
        return f"WALRecord({type_names.get(self.type, '?')}, txn={self.txn_id}, ts={self.timestamp})"


class WALWriter:
    """WAL 写入器（支持并发写入，内部加锁）"""

    def __init__(self, path: str):
        self.path = path
        self._fd = None
        self._lock = threading.Lock()
        self._seq = 0

    def open(self):
        """打开或创建 WAL 文件"""
        exists = os.path.exists(self.path)
        self._fd = open(self.path, 'ab')
        if not exists or os.path.getsize(self.path) == 0:
            # 写入 header
            header = struct.pack(WAL_HEADER_FMT, WAL_MAGIC, 1, 4096, 0)
            self._fd.write(header)
            self._fd.flush()
        self._fd.seek(0, os.SEEK_END)

    def close(self):
        if self._fd:
            self._fd.flush()
            # 不 close fd，让 os 管理（实际使用中需要正确关闭）
            self._fd = None

    def append(self, record: WALRecord):
        """追加一条记录"""
        data = record.serialize()
        with self._lock:
            if self._fd:
                self._fd.write(data)

    def sync(self):
        """强制刷盘"""
        with self._lock:
            if self._fd:
                self._fd.flush()
                os.fsync(self._fd.fileno())

    def truncate(self):
        """
        截断 WAL 文件（major compact 后调用）。
        数据已全部持久化到 SSTable，WAL 可安全清空。
        """
        with self._lock:
            if self._fd:
                self._fd.close()
            self._fd = open(self.path, 'wb')
            header = struct.pack(WAL_HEADER_FMT, WAL_MAGIC, 1, 4096, 0)
            self._fd.write(header)
            self._fd.flush()
            os.fsync(self._fd.fileno())

    def write_record(self, record: WALRecord):
        """写入并立即刷盘"""
        self.append(record)
        self.sync()


class WALReader:
    """WAL 读取器（用于崩溃恢复）"""

    def __init__(self, path: str):
        self.path = path

    def read_all(self) -> Tuple[List[WALRecord], bool]:
        """
        读取所有有效的 WAL 记录。
        返回 (records, is_valid)
        """
        if not os.path.exists(self.path):
            return [], True

        try:
            with open(self.path, 'rb') as f:
                data = f.read()
        except Exception:
            return [], False

        if len(data) < struct.calcsize(WAL_HEADER_FMT):
            return [], False

        magic = struct.unpack('<I', data[:4])[0]
        if magic != WAL_MAGIC:
            return [], False

        offset = struct.calcsize(WAL_HEADER_FMT)
        records = []

        while offset + WAL_RECORD_HEADER_SIZE <= len(data):
            rec_type, txn_id, timestamp, key_len = struct.unpack(
                WAL_RECORD_FMT, data[offset:offset + WAL_RECORD_HEADER_SIZE])

            rec_offset = offset + WAL_RECORD_HEADER_SIZE
            if rec_offset + key_len > len(data):
                break  # 不完整记录，忽略

            key = data[rec_offset:rec_offset + key_len]
            rec_offset += key_len

            if rec_offset + 4 > len(data):
                break
            value_len = struct.unpack('<I', data[rec_offset:rec_offset + 4])[0]
            rec_offset += 4

            if rec_offset + value_len + 1 + 4 > len(data):
                break
            value = data[rec_offset:rec_offset + value_len]
            rec_offset += value_len
            is_delete = struct.unpack('<?', data[rec_offset:rec_offset + 1])[0]
            rec_offset += 1
            stored_crc = struct.unpack('<I', data[rec_offset:rec_offset + 4])[0]

            rec_end = rec_offset + 4
            computed_crc = zlib.crc32(data[offset:rec_offset]) & 0xFFFFFFFF
            if stored_crc != computed_crc:
                break  # 校验失败，后续记录不可信

            record = WALRecord(rec_type, txn_id, timestamp, key, value, is_delete)
            records.append(record)
            offset = rec_end

        return records, True

    def verify(self) -> bool:
        """验证 WAL 文件完整性"""
        _, valid = self.read_all()
        return valid
