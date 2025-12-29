# wal/checkpoint.py

import os
import logging
from pathlib import Path
from wal.record import CHECKPOINT
from wal.writer import WALWriter
from wal.reader import WALReader
from kv.store import KVStore


logger = logging.getLogger(__name__)

SNAPSHOT_FILE = "snapshot.bin"
CHECKPOINT_META = "checkpoint.meta"


def truncate_wal(data_dir: str, checkpoint_lsn: int, wal: WALWriter):
    """
    Delete WAL segments whose max LSN <= checkpoint_lsn.
    Skips the currently active segment that WALWriter has open.
    """
    data_dir = Path(data_dir)
    reader = WALReader(data_dir)
    
    # Get current active segment path
    current_segment_path = wal._segment_path(wal.current_segment)
    
    segment_max_lsn = {}

    # Scan WAL to find max LSN per segment
    # Suppress warnings about partial records during scanning (expected at tail)
    reader_logger = logging.getLogger('wal.reader')
    original_level = reader_logger.getEffectiveLevel()
    reader_logger.setLevel(logging.ERROR)  # Only show errors, suppress warnings
    
    try:
        for wal_path in reader._wal_files():
            max_lsn = 0
            for record in reader._read_single_file(wal_path):
                max_lsn = max(max_lsn, record.lsn)

            segment_max_lsn[wal_path] = max_lsn
    finally:
        reader_logger.setLevel(original_level)  # Restore original log level

    # Delete safe segments (but not the current active one)
    deleted_count = 0
    for path, max_lsn in segment_max_lsn.items():
        if max_lsn <= checkpoint_lsn:
            # Skip current active segment - it's still open
            if path == current_segment_path:
                logger.debug(f"Skipping current active segment {path.name}")
                continue
                
            logger.info(f"Truncating WAL segment {path.name} (max_lsn={max_lsn})")
            try:
                path.unlink()
                deleted_count += 1
            except PermissionError:
                logger.warning(f"Could not delete {path.name} - file may be in use")
    
    logger.info(f"Truncated {deleted_count} WAL segment(s)")


def create_checkpoint(store: KVStore, wal: WALWriter, data_dir: str):
    data_dir = Path(data_dir)

    # 1. Flush WAL
    durable_lsn = wal.flush()
    logger.info(f"Checkpoint started at LSN {durable_lsn}")

    # 2. Write snapshot.tmp
    tmp_path = data_dir / "snapshot.tmp"
    with open(tmp_path, "wb") as f:
        f.write(store.serialize())
        f.flush()
        os.fsync(f.fileno())

    # 3. Atomic rename
    snapshot_path = data_dir / SNAPSHOT_FILE
    os.replace(tmp_path, snapshot_path)

    # 4. Persist checkpoint_lsn (use durable_lsn, not store.applied_lsn)
    meta_path = data_dir / CHECKPOINT_META
    with open(meta_path, "w") as f:
        f.write(str(durable_lsn))
        f.flush()
        os.fsync(f.fileno())

    # 5. Write CHECKPOINT record
    wal.append(CHECKPOINT, b"", b"")
    checkpoint_record_lsn = wal.flush()  # Get LSN after CHECKPOINT record
    
    logger.info(f"Checkpoint completed at LSN {checkpoint_record_lsn}")
    
    # 6. Truncate old WAL segments (use checkpoint_record_lsn to include CHECKPOINT record)
    truncate_wal(str(data_dir), checkpoint_record_lsn, wal)