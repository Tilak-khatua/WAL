import shutil
from wal.writer import WALWriter
from wal.recovery import recover
from wal.record import SET, DELETE


def setup_function():
    shutil.rmtree("data", ignore_errors=True)


def test_recovery_replays_writes():
    wal = WALWriter("data")

    wal.append(SET, b"a", b"1")
    wal.append(SET, b"b", b"2")
    wal.flush()
    wal.close()

    store = recover("data")

    assert store.get(b"a") == b"1"
    assert store.get(b"b") == b"2"


def test_recovery_handles_delete():
    wal = WALWriter("data")

    wal.append(SET, b"a", b"1")
    wal.append(DELETE, b"a", b"")
    wal.flush()
    wal.close()

    store = recover("data")

    assert store.get(b"a") is None


def test_recovery_is_idempotent():
    wal = WALWriter("data")

    wal.append(SET, b"a", b"1")
    wal.flush()
    wal.close()

    store = recover("data")

    # Replay again (simulating restart)
    store2 = recover("data")

    assert store2.get(b"a") == b"1"
