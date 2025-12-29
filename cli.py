# cli.py

import os
import sys
import logging
import shlex

from wal.writer import WALWriter
from wal.recovery import recover
from wal.checkpoint import create_checkpoint
from wal.record import SET, DELETE, WALRecord
from wal.reader import WALCorruptionError


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

DATA_DIR = "data"


def main():
    try:
        print("🔄 Recovering state...")
        store = recover(DATA_DIR)
        print(f"   Recovered to LSN {store.applied_lsn}")
    except WALCorruptionError as e:
        print(f"\n❌ ERROR: WAL corruption detected!")
        print(f"   {e}")
        print(f"\n💡 Solution: The WAL file is corrupted. To fix this:")
        print(f"   1. Delete the 'data' directory: Remove-Item -Recurse -Force data")
        print(f"   2. Restart the CLI: python cli.py")
        print(f"\n   This will start with a clean state.")
        sys.exit(1)

    wal = WALWriter(DATA_DIR)
    print(f"   WAL initialized at LSN {wal.next_lsn}")

    print("✅ Ready. Commands: put/get/del/checkpoint/crash/exit")

    while True:
        try:
            cmd = input("> ").strip()
        except EOFError:
            break

        if not cmd:
            continue

        # Parse command with proper quote handling
        try:
            parts = shlex.split(cmd)
        except ValueError as e:
            print(f"Error parsing command: {e}")
            continue
        
        if not parts:
            continue
            
        action = parts[0].lower()

        # --------------------
        # PUT
        # --------------------
        if action == "put":
            if len(parts) != 3:
                print("Usage: put <key> <value>")
                continue

            key = parts[1].encode()
            value = parts[2].encode()

            lsn = wal.append(SET, key, value)
            wal.flush()

            # Apply only after durability using proper apply method
            record = WALRecord(
                lsn=lsn,
                timestamp_ns=0,  # Not needed for apply
                op=SET,
                key=key,
                value=value
            )
            store.apply(record)
            logger.debug(f"PUT {key.decode()}={value.decode()} at LSN {lsn}")

            print("OK")

        # --------------------
        # GET
        # --------------------
        elif action == "get":
            if len(parts) != 2:
                print("Usage: get <key>")
                continue

            key = parts[1].encode()
            value = store.get(key)

            if value is None:
                print("(nil)")
            else:
                print(value.decode())

        # --------------------
        # DELETE
        # --------------------
        elif action == "del":
            if len(parts) != 2:
                print("Usage: del <key>")
                continue

            key = parts[1].encode()

            lsn = wal.append(DELETE, key, b"")
            wal.flush()

            # Apply only after durability using proper apply method
            record = WALRecord(
                lsn=lsn,
                timestamp_ns=0,  # Not needed for apply
                op=DELETE,
                key=key,
                value=b""
            )
            store.apply(record)
            logger.debug(f"DELETE {key.decode()} at LSN {lsn}")

            print("OK")

        # --------------------
        # CHECKPOINT
        # --------------------
        elif action == "checkpoint":
            create_checkpoint(store, wal, DATA_DIR)
            print(f"📸 Checkpoint created at LSN {wal.durable_lsn}")

        # --------------------
        # CRASH
        # --------------------
        elif action == "crash":
            print("💥 Simulating crash!")
            os._exit(1)

        # --------------------
        # EXIT
        # --------------------
        elif action == "exit":
            wal.close()
            print("Bye 👋")
            break

        else:
            print("Unknown command")

    wal.close()


if __name__ == "__main__":
    main()
