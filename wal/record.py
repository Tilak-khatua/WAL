import struct
import time
import zlib
from dataclasses import dataclass

# =====================
# Constants
# =====================

MAGIC = b"WAL1"
VERSION = 1

SET = 1
DELETE = 2
CHECKPOINT = 3

# Big-endian
HEADER_FORMAT = ">4sB I Q Q B I I"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
CRC_SIZE = 4


# =====================
# Data Model
# =====================

@dataclass
class WALRecord:
    lsn: int
    timestamp_ns: int
    op: int
    key: bytes
    value: bytes


# =====================
# Encoder
# =====================

def encode_record(
    lsn: int,
    op: int,
    key: bytes = b"",
    value: bytes = b"",
) -> bytes:
    """
    Encode a WAL record into binary form.
    """
    timestamp_ns = time.time_ns()
    key_len = len(key)
    value_len = len(value)

    record_len = HEADER_SIZE + key_len + value_len + CRC_SIZE

    header = struct.pack(
        HEADER_FORMAT,
        MAGIC,
        VERSION,
        record_len,
        lsn,
        timestamp_ns,
        op,
        key_len,
        value_len,
    )

    payload = key + value
    crc = zlib.crc32(header + payload) & 0xffffffff

    return header + payload + struct.pack(">I", crc)


# =====================
# Decoder
# =====================

def decode_record(buffer: bytes) -> WALRecord:
    """
    Decode a full WAL record buffer.
    Raises ValueError on corruption.
    """
    if len(buffer) < HEADER_SIZE + CRC_SIZE:
        raise ValueError("Buffer too small to be a WAL record")

    header = buffer[:HEADER_SIZE]

    (
        magic,
        version,
        record_len,
        lsn,
        timestamp_ns,
        op,
        key_len,
        value_len,
    ) = struct.unpack(HEADER_FORMAT, header)

    if magic != MAGIC:
        raise ValueError("Invalid WAL magic")

    if version != VERSION:
        raise ValueError("Unsupported WAL version")

    if record_len != len(buffer):
        raise ValueError("WAL record length mismatch")

    expected_payload_len = key_len + value_len
    expected_body_len = expected_payload_len + CRC_SIZE

    body = buffer[HEADER_SIZE:]

    if len(body) != expected_body_len:
        raise ValueError("Invalid WAL payload length")

    payload = body[:-CRC_SIZE]
    crc_expected = struct.unpack(">I", body[-CRC_SIZE:])[0]
    crc_actual = zlib.crc32(header + payload) & 0xffffffff

    if crc_actual != crc_expected:
        raise ValueError("WAL CRC mismatch")

    key = payload[:key_len]
    value = payload[key_len:]

    return WALRecord(
        lsn=lsn,
        timestamp_ns=timestamp_ns,
        op=op,
        key=key,
        value=value,
    )


# =====================
# Partial Record Detection
# =====================

def is_partial_record(buffer: bytes) -> bool:
    """
    Returns True if buffer contains an incomplete WAL record.
    """
    if len(buffer) < HEADER_SIZE:
        return True

    try:
        _, _, record_len, *_ = struct.unpack(
            HEADER_FORMAT, buffer[:HEADER_SIZE]
        )
    except struct.error:
        return True

    return len(buffer) < record_len
