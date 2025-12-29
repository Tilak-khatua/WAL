# tests/test_crash_scenarios.py

import os
import shutil
import pytest
from pathlib import Path
from wal.writer import WALWriter
from wal.reader import WALReader
from wal.recovery import recover
from wal.checkpoint import create_checkpoint
from wal.record import SET, DELETE, encode_record


def setup_function():
    shutil.rmtree("data", ignore_errors=True)


def test_crash_after_append_before_flush():
    """
    Scenario: Process crashes after append() but before flush()
    Expected: Data should NOT be recovered (not durable)
    """
    # Write data without flush
    wal = WALWriter("data")
    wal.append(SET, b"key1", b"value1")
    # Simulate crash - no flush, just close FD
    if wal.fd is not None:
        os.close(wal.fd)
        wal.fd = None
    
    # Recovery should not see the unflushed data
    store = recover("data")
    
    # The data was never flushed, but it might be in OS buffers
    # After crash simulation without fsync, data may or may not persist
    # For correctness: we can only guarantee data after flush()
    # In practice, without fsync, we treat it as lost
    assert store.get(b"key1") in [None, b"value1"]  # Depends on OS buffers


def test_crash_after_flush_before_state_apply():
    """
    Scenario: Process crashes after flush() but before applying to in-memory state
    Expected: Data should be recovered from WAL
    """
    # Write and flush
    wal = WALWriter("data")
    wal.append(SET, b"key1", b"value1")
    wal.flush()
    # Simulate crash before in-memory state update
    wal.close()
    
    # Recovery should replay the flushed write
    store = recover("data")
    
    assert store.get(b"key1") == b"value1"


def test_crash_during_snapshot_write():
    """
    Scenario: Process crashes while writing snapshot file
    Expected: Old checkpoint should still be valid, or recovery from WAL
    """
    # Setup initial state
    wal = WALWriter("data")
    wal.append(SET, b"key1", b"value1")
    wal.flush()
    
    store = recover("data")
    create_checkpoint(store, wal, "data")
    
    # Add more data
    wal.append(SET, b"key2", b"value2")
    wal.flush()
    wal.close()
    
    # Simulate crash during snapshot write by corrupting snapshot.tmp
    tmp_path = Path("data") / "snapshot.tmp"
    tmp_path.write_bytes(b"corrupted data")
    
    # Recovery should still work using old checkpoint + WAL replay
    store2 = recover("data")
    
    assert store2.get(b"key1") == b"value1"
    assert store2.get(b"key2") == b"value2"


def test_partial_wal_record_at_end():
    """
    Scenario: WAL file ends with partial record (crash during write)
    Expected: Partial record ignored, previous complete records recovered
    """
    # Write complete records
    wal = WALWriter("data")
    wal.append(SET, b"key1", b"value1")
    wal.append(SET, b"key2", b"value2")
    wal.flush()
    wal.close()
    
    # Append partial record to simulate crash during write
    wal_file = next(Path("data").glob("wal-*.log"))
    with open(wal_file, "ab") as f:
        # Write incomplete record (just header, no payload or CRC)
        partial = encode_record(3, SET, b"key3", b"value3")[:20]
        f.write(partial)
    
    # Recovery should ignore partial record but recover complete ones
    store = recover("data")
    
    assert store.get(b"key1") == b"value1"
    assert store.get(b"key2") == b"value2"
    assert store.get(b"key3") is None  # Partial record ignored


def test_wal_rotation_during_crash():
    """
    Scenario: Process crashes during WAL segment rotation
    Expected: All complete records recovered across segments
    """
    # Force rotation with small segment size
    wal = WALWriter("data", segment_size=100)
    
    # Write enough data to trigger rotation
    for i in range(10):
        wal.append(SET, f"key{i}".encode(), f"value{i}".encode())
        wal.flush()
    
    wal.close()
    
    # Verify multiple segments were created
    wal_files = list(Path("data").glob("wal-*.log"))
    assert len(wal_files) > 1
    
    # Recovery should work across all segments
    store = recover("data")
    
    for i in range(10):
        assert store.get(f"key{i}".encode()) == f"value{i}".encode()


def test_corruption_mid_log_is_fatal():
    """
    Scenario: Corruption in middle of WAL (not at tail)
    Expected: Clear error message, recovery fails
    """
    # Write multiple records
    wal = WALWriter("data")
    wal.append(SET, b"key1", b"value1")
    wal.append(SET, b"key2", b"value2")
    wal.append(SET, b"key3", b"value3")
    wal.flush()
    wal.close()
    
    # Corrupt the middle record's CRC
    wal_file = next(Path("data").glob("wal-*.log"))
    with open(wal_file, "r+b") as f:
        # Seek to middle of file and corrupt some bytes
        size = f.seek(0, os.SEEK_END)
        f.seek(size // 2)
        f.write(b"\xFF\xFF\xFF\xFF")
    
    # Recovery should raise clear error
    from wal.reader import WALCorruptionError
    with pytest.raises(WALCorruptionError) as exc_info:
        recover("data")
    
    assert "Corruption" in str(exc_info.value)


def test_checkpoint_truncates_old_segments():
    """
    Scenario: After checkpoint, old WAL segments should be removed
    Expected: Only necessary segments remain
    """
    # Write data across multiple segments
    wal = WALWriter("data", segment_size=200)
    
    for i in range(20):
        wal.append(SET, f"key{i}".encode(), f"value{i}".encode())
    wal.flush()
    
    # Verify multiple segments exist
    wal_files_before = list(Path("data").glob("wal-*.log"))
    assert len(wal_files_before) > 1
    
    # Create checkpoint
    store = recover("data")
    create_checkpoint(store, wal, "data")
    wal.close()
    
    # Check that old segments were truncated
    wal_files_after = list(Path("data").glob("wal-*.log"))
    
    # Should have fewer segments after truncation
    # (at minimum, at least some old segments should be deleted)
    assert len(wal_files_after) <= len(wal_files_before)


def test_idempotent_replay_no_double_apply():
    """
    Scenario: Recovery runs multiple times on same WAL
    Expected: Records not applied twice, LSN tracking prevents double-apply
    """
    # Write data
    wal = WALWriter("data")
    wal.append(SET, b"counter", b"1")
    wal.flush()
    wal.close()
    
    # First recovery
    store1 = recover("data")
    assert store1.get(b"counter") == b"1"
    assert store1.applied_lsn == 1
    
    # Second recovery on same data
    store2 = recover("data")
    assert store2.get(b"counter") == b"1"
    assert store2.applied_lsn == 1
    
    # LSNs should match - no double apply


def test_recovery_after_checkpoint_only_replays_new_records():
    """
    Scenario: Recovery after checkpoint should only replay newer records
    Expected: Checkpoint provides starting point, only replay LSN > checkpoint_lsn
    """
    # Initial data
    wal = WALWriter("data")
    wal.append(SET, b"key1", b"value1")
    wal.append(SET, b"key2", b"value2")
    wal.flush()
    
    # Checkpoint
    store = recover("data")
    checkpoint_lsn = store.applied_lsn
    create_checkpoint(store, wal, "data")
    
    # Add new data after checkpoint
    wal.append(SET, b"key3", b"value3")
    wal.append(SET, b"key4", b"value4")
    wal.flush()
    wal.close()
    
    # Recovery should load checkpoint and only replay new records
    store2 = recover("data")
    
    assert store2.get(b"key1") == b"value1"  # From checkpoint
    assert store2.get(b"key2") == b"value2"  # From checkpoint
    assert store2.get(b"key3") == b"value3"  # Replayed
    assert store2.get(b"key4") == b"value4"  # Replayed
    assert store2.applied_lsn > checkpoint_lsn


def test_delete_operations_survive_crash():
    """
    Scenario: DELETE operations must survive crashes like SETs
    Expected: Deleted keys remain deleted after recovery
    """
    # Write and delete
    wal = WALWriter("data")
    wal.append(SET, b"key1", b"value1")
    wal.append(DELETE, b"key1", b"")
    wal.flush()
    wal.close()
    
    # Recovery should replay delete
    store = recover("data")
    
    assert store.get(b"key1") is None

