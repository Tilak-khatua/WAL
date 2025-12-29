import os
import shutil
from wal.writer import WALWriter
from wal.record import SET


def setup_function():
    shutil.rmtree("data", ignore_errors=True)


def test_append_and_flush():
    wal = WALWriter("data", segment_size=1024)

    lsn1 = wal.append(SET, b"a", b"1")
    lsn2 = wal.append(SET, b"b", b"2")

    assert lsn1 == 1
    assert lsn2 == 2
    assert wal.durable_lsn == 0

    durable = wal.flush()
    assert durable == 2
    assert wal.durable_lsn == 2

    wal.close()


def test_segment_rotation():
    wal = WALWriter("data", segment_size=100)

    for i in range(10):
        wal.append(SET, b"x", b"y")

    wal.flush()
    wal.close()

    files = os.listdir("data")
    wal_files = [f for f in files if f.startswith("wal-")]

    assert len(wal_files) > 1
