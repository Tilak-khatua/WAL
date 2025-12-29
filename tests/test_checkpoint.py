# tests/test_checkpoint.py

import shutil
from wal.writer import WALWriter
from wal.recovery import recover
from wal.checkpoint import create_checkpoint
from wal.record import SET


def setup_function():
    shutil.rmtree("data", ignore_errors=True)


def test_checkpoint_and_recovery():
    wal = WALWriter("data")

    wal.append(SET, b"a", b"1")
    wal.flush()

    store = recover("data")
    create_checkpoint(store, wal, "data")
    wal.close()

    # Add more data after checkpoint
    wal2 = WALWriter("data")
    wal2.append(SET, b"b", b"2")
    wal2.flush()
    wal2.close()

    recovered = recover("data")

    assert recovered.get(b"a") == b"1"
    assert recovered.get(b"b") == b"2"
