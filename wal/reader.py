import os
import logging
from pathlib import Path
from typing import Iterator

from wal.record import (
    HEADER_SIZE,
    decode_record,
    is_partial_record,
)


logger = logging.getLogger(__name__)


class WALCorruptionError(Exception):
    pass


class WALReader:
    def __init__(self, data_dir: str):
        self.data_dir = Path(data_dir)

    # -------------------------
    # Internal helpers
    # -------------------------

    def _wal_files(self):
        """
        Return WAL segment paths sorted by segment number.
        """
        if not self.data_dir.exists():
            return []
        
        files = [
            f for f in self.data_dir.iterdir()
            if f.name.startswith("wal-") and f.name.endswith(".log")
        ]
        return sorted(files)

    # -------------------------
    # Public API
    # -------------------------

    def read_all(self) -> Iterator:
        """
        Sequentially read all WAL records across segments.
        """
        for wal_path in self._wal_files():
            yield from self._read_single_file(wal_path)

    def _read_single_file(self, path: Path) -> Iterator:
        # On Windows, we MUST use os.O_BINARY to prevent line-ending conversion
        flags = os.O_RDONLY
        if hasattr(os, 'O_BINARY'):
            flags |= os.O_BINARY
            
        fd = os.open(path, flags)
        records_read = 0

        try:
            buffer = b""

            while True:
                chunk = os.read(fd, 4096)
                if not chunk:
                    if buffer:
                        logger.warning(f"Partial record at tail of {path.name} (size={len(buffer)} bytes) - ignoring")
                    logger.debug(f"Read {records_read} record(s) from {path.name}")
                    return  # clean EOF

                buffer += chunk

                while True:
                    if len(buffer) < HEADER_SIZE:
                        break

                    if is_partial_record(buffer):
                        # Incomplete record at tail → recoverable
                        break

                    # Extract full record
                    _, _, record_len, *_ = self._peek_header(buffer)

                    record_bytes = buffer[:record_len]
                    buffer = buffer[record_len:]

                    try:
                        record = decode_record(record_bytes)
                        records_read += 1
                    except ValueError as e:
                        logger.error(f"Corruption detected in {path.name}: {e}")
                        raise WALCorruptionError(
                            f"Corruption in {path.name}: {e}"
                        )

                    yield record

        finally:
            os.close(fd)

    def _peek_header(self, buffer: bytes):
        """
        Peek header without validating full record.
        """
        from wal.record import HEADER_FORMAT
        import struct

        return struct.unpack(
            HEADER_FORMAT,
            buffer[:HEADER_SIZE]
        )
