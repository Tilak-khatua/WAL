# kv/store.py

from typing import Dict
import pickle
from wal.record import WALRecord, SET, DELETE


class KVStore:
    def __init__(self):
        self._data: Dict[bytes, bytes] = {}
        self.applied_lsn: int = 0

    def apply(self, record: WALRecord):
        if record.lsn <= self.applied_lsn:
            return

        if record.op == SET:
            self._data[record.key] = record.value
        elif record.op == DELETE:
            self._data.pop(record.key, None)

        self.applied_lsn = record.lsn

    def get(self, key: bytes):
        return self._data.get(key)

    # ---------- Snapshot support ----------

    def serialize(self) -> bytes:
        return pickle.dumps(
            {
                "data": self._data,
                "lsn": self.applied_lsn,
            }
        )

    @staticmethod
    def deserialize(blob: bytes) -> "KVStore":
        obj = pickle.loads(blob)
        store = KVStore()
        store._data = obj["data"]
        store.applied_lsn = obj["lsn"]
        return store
