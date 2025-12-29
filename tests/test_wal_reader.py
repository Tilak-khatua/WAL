import os
import shutil
from wal.writer import WALWriter
from wal.reader import WALReader, WALCorruptionError
from wal.record import SET


def setup_function():
    shutil.rmtree("data", ignore_errors=True)


def test_read_multiple_segments():
    wal = WALWriter("data", segment_size=100)

    for i in range(10):
        wal.append(SET, b"k", str(i).encode())

    wal.flush()
    wal.close()

    reader = WALReader("data")
    records = list(reader.read_all())

    assert len(records) == 10
    assert records[0].lsn == 1
    assert records[-1].lsn == 10


def test_partial_tail_record_stops_cleanly():
    wal = WALWriter("data", segment_size=1024)

    wal.append(SET, b"a", b"1")
    wal.flush()
    wal.close()

    # Truncate file mid-record
    wal_file = next(
        p for p in wal.data_dir.iterdir()
        if p.name.startswith("wal-")
    )

    with open(wal_file, "r+b") as f:
        f.truncate(20)

    reader = WALReader("data")
    records = list(reader.read_all())

    # Partial tail ignored
    assert len(records) == 0


def test_crc_corruption_is_fatal():
    wal = WALWriter("data")

    wal.append(SET, b"a", b"1")
    wal.flush()
    wal.close()

    wal_file = next(
        p for p in wal.data_dir.iterdir()
        if p.name.startswith("wal-")
    )

    # Corrupt the CRC (last byte of the file)
    with open(wal_file, "r+b") as f:
        f.seek(-1, os.SEEK_END)
        f.write(b"\x00")

    reader = WALReader("data")

    try:
        list(reader.read_all())
        assert False, "Expected WALCorruptionError"
    except WALCorruptionError:
        pass

