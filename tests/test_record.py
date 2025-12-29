import pytest
from wal.record import (
    encode_record,
    decode_record,
    is_partial_record,
    SET,
)


def test_encode_decode_roundtrip():
    record_bytes = encode_record(
        lsn=1,
        op=SET,
        key=b"foo",
        value=b"bar",
    )

    record = decode_record(record_bytes)

    assert record.lsn == 1
    assert record.op == SET
    assert record.key == b"foo"
    assert record.value == b"bar"


def test_crc_corruption_detected():
    record_bytes = bytearray(
        encode_record(1, SET, b"a", b"b")
    )

    # Corrupt the CRC
    record_bytes[-1] ^= 0xFF

    with pytest.raises(ValueError):
        decode_record(bytes(record_bytes))


def test_partial_record_detection():
    record_bytes = encode_record(
        lsn=1,
        op=SET,
        key=b"a",
        value=b"b",
    )

    partial = record_bytes[:10]

    assert is_partial_record(partial) is True


def test_full_record_not_partial():
    record_bytes = encode_record(
        lsn=1,
        op=SET,
        key=b"x",
        value=b"y",
    )

    assert is_partial_record(record_bytes) is False
