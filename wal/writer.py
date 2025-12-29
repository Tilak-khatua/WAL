# wal/writer.py

import os
import logging
from pathlib import Path
from wal.record import encode_record, SET, DELETE, CHECKPOINT
from wal.reader import WALReader


logger = logging.getLogger(__name__)


class WALWriter:
    def __init__(
        self,
        data_dir: str,
        segment_size: int = 1024 * 1024,
    ):
        self.data_dir = Path(data_dir)
        self.segment_size = segment_size

        self.data_dir.mkdir(parents=True, exist_ok=True)

        # 🔥 Load last LSN BEFORE opening a new segment
        last_lsn = self._load_last_lsn()
        self.next_lsn = last_lsn + 1
        self.durable_lsn = last_lsn

        self.current_segment = 1
        self.current_size = 0
        self.fd = None

        self._open_new_segment()

    # -------------------------
    # INTERNAL HELPERS
    # -------------------------

    def _load_last_lsn(self) -> int:
        """
        Scan existing WAL files and return max LSN.
        """
        if not self.data_dir.exists():
            return 0

        reader = WALReader(self.data_dir)
        max_lsn = 0

        for record in reader.read_all():
            max_lsn = max(max_lsn, record.lsn)

        return max_lsn

    def _segment_path(self, segment_no: int) -> Path:
        return self.data_dir / f"wal-{segment_no:08d}.log"

    def _open_new_segment(self):
        if self.fd is not None:
            os.close(self.fd)

        path = self._segment_path(self.current_segment)
        
        # On Windows, we MUST use os.O_BINARY to prevent line-ending conversion
        flags = os.O_CREAT | os.O_WRONLY | os.O_APPEND
        if hasattr(os, 'O_BINARY'):
            flags |= os.O_BINARY
            
        self.fd = os.open(path, flags, 0o644)
        self.current_size = os.lseek(self.fd, 0, os.SEEK_END)
        logger.info(f"Opened WAL segment {path.name} (size={self.current_size})")

    def _rotate_if_needed(self, record_size: int):
        if self.current_size + record_size > self.segment_size:
            logger.info(f"Rotating to new WAL segment (current_size={self.current_size})")
            self.current_segment += 1
            self._open_new_segment()

    # -------------------------
    # PUBLIC API
    # -------------------------

    def append(self, op: int, key: bytes = b"", value: bytes = b"") -> int:
        record = encode_record(self.next_lsn, op, key, value)
        record_size = len(record)

        self._rotate_if_needed(record_size)

        # Write all bytes (with O_APPEND, automatically goes to end)
        bytes_written = 0
        while bytes_written < record_size:
            n = os.write(self.fd, record[bytes_written:])
            bytes_written += n
            
        self.current_size += record_size

        lsn = self.next_lsn
        self.next_lsn += 1

        return lsn

    def flush(self) -> int:
        os.fsync(self.fd)
        self.durable_lsn = self.next_lsn - 1
        logger.debug(f"WAL flushed to LSN {self.durable_lsn}")
        return self.durable_lsn

    def close(self):
        if self.fd is not None:
            os.fsync(self.fd)
            os.close(self.fd)
            self.fd = None
