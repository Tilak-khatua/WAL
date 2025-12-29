# tests/test_performance.py

import shutil
import time
from wal.writer import WALWriter
from wal.record import SET


def setup_function():
    shutil.rmtree("data", ignore_errors=True)


def test_write_throughput():
    """
    Benchmark: Measure write throughput
    Expected: ~2k writes/sec for small records
    """
    wal = WALWriter("data", segment_size=10 * 1024 * 1024)  # 10MB segments
    
    num_writes = 5000
    key = b"benchmark_key"
    value = b"benchmark_value_" + b"x" * 100  # ~120 byte records
    
    start = time.time()
    
    for i in range(num_writes):
        wal.append(SET, key, value)
        # Flush every 100 writes (batched fsync)
        if i % 100 == 0:
            wal.flush()
    
    # Final flush
    wal.flush()
    elapsed = time.time() - start
    wal.close()
    
    throughput = num_writes / elapsed
    
    print(f"\n{'='*60}")
    print(f"Performance Benchmark Results")
    print(f"{'='*60}")
    print(f"Total writes:     {num_writes}")
    print(f"Elapsed time:     {elapsed:.2f}s")
    print(f"Throughput:       {throughput:.0f} writes/sec")
    print(f"Avg latency:      {(elapsed/num_writes)*1000:.2f}ms")
    print(f"{'='*60}\n")
    
    # Assert meets requirement (with some buffer for slower machines)
    assert throughput > 1000, f"Throughput {throughput:.0f} writes/sec is below minimum (1000)"


def test_recovery_speed():
    """
    Benchmark: Measure recovery time
    Expected: Fast recovery even with many records
    """
    # Write data
    wal = WALWriter("data", segment_size=10 * 1024 * 1024)
    
    num_writes = 10000
    for i in range(num_writes):
        wal.append(SET, f"key{i}".encode(), f"value{i}".encode())
    
    wal.flush()
    wal.close()
    
    # Measure recovery time
    from wal.recovery import recover
    
    start = time.time()
    store = recover("data")
    elapsed = time.time() - start
    
    records_per_sec = num_writes / elapsed if elapsed > 0 else float('inf')
    
    print(f"\n{'='*60}")
    print(f"Recovery Performance")
    print(f"{'='*60}")
    print(f"Records replayed: {num_writes}")
    print(f"Recovery time:    {elapsed:.3f}s")
    print(f"Replay speed:     {records_per_sec:.0f} records/sec")
    print(f"{'='*60}\n")
    
    assert store.applied_lsn == num_writes
    assert elapsed < 5.0, f"Recovery too slow: {elapsed:.2f}s for {num_writes} records"


def test_checkpoint_overhead():
    """
    Benchmark: Measure checkpoint creation time
    Expected: Reasonable checkpoint overhead
    """
    from wal.recovery import recover
    from wal.checkpoint import create_checkpoint
    
    # Setup data
    wal = WALWriter("data")
    
    for i in range(1000):
        wal.append(SET, f"key{i}".encode(), f"value{i}".encode())
    
    wal.flush()
    store = recover("data")
    
    # Measure checkpoint time
    start = time.time()
    create_checkpoint(store, wal, "data")
    elapsed = time.time() - start
    
    wal.close()
    
    print(f"\n{'='*60}")
    print(f"Checkpoint Performance")
    print(f"{'='*60}")
    print(f"Records in store: 1000")
    print(f"Checkpoint time:  {elapsed:.3f}s")
    print(f"{'='*60}\n")
    
    assert elapsed < 1.0, f"Checkpoint too slow: {elapsed:.3f}s"

