# wal/recovery.py

import logging
from pathlib import Path
from wal.reader import WALReader, WALCorruptionError
from wal.record import CHECKPOINT
from kv.store import KVStore
from wal.checkpoint import SNAPSHOT_FILE, CHECKPOINT_META


logger = logging.getLogger(__name__)


def recover(data_dir: str) -> KVStore:
    data_dir = Path(data_dir)

    # 1. Load snapshot if exists
    snapshot_path = data_dir / SNAPSHOT_FILE
    meta_path = data_dir / CHECKPOINT_META

    if snapshot_path.exists() and meta_path.exists():
        with open(snapshot_path, "rb") as f:
            store = KVStore.deserialize(f.read())

        checkpoint_lsn = int(meta_path.read_text())
        logger.info(f"Loaded checkpoint at LSN {checkpoint_lsn}")
    else:
        store = KVStore()
        checkpoint_lsn = 0
        logger.info("No checkpoint found, starting from empty state")

    # 2. Replay WAL after checkpoint (if WAL files exist)
    if not data_dir.exists():
        logger.info("No data directory found, starting fresh")
        return store
    
    reader = WALReader(data_dir)
    replayed_count = 0

    try:
        for record in reader.read_all():
            if record.lsn > checkpoint_lsn:
                # Skip CHECKPOINT records during replay
                if record.op == CHECKPOINT:
                    logger.debug(f"Skipping CHECKPOINT record at LSN {record.lsn}")
                    continue
                
                store.apply(record)
                replayed_count += 1
    except WALCorruptionError as e:
        logger.error(f"WAL corruption detected: {e}")
        logger.error("Recovery cannot proceed. The WAL file is corrupted.")
        logger.error("To fix: Delete the 'data' directory and restart.")
        raise

    logger.info(f"Recovery complete: replayed {replayed_count} record(s), final LSN {store.applied_lsn}")
    return store
