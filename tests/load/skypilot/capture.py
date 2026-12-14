"""Transfer a closed snapshot as authenticated text frames via sky exec."""

import base64
import os
import sys
from pathlib import Path

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

MARKER = b"URDR_SNAPSHOT "
CHUNK = 2048


def snapshot(root, key):
    db = root / "otelop.duckdb"
    if (
        not (root / "done").is_file()
        or (root / "failed").exists()
        or db.with_suffix(".duckdb.wal").exists()
        or not db.stat().st_size
    ):
        raise RuntimeError("Missing or uncheckpointed otelop database")
    # A fresh key per transfer. The final authenticated empty record detects
    # truncation, and the implicit sequence number rejects gaps and repeats.
    cipher = AESGCM(key)
    index = 0
    with db.open("rb") as src:
        while True:
            block = src.read(CHUNK)
            frame = cipher.encrypt(index.to_bytes(12, "big"), block, None)
            sys.stdout.buffer.write(MARKER + base64.b64encode(frame) + b"\n")
            if not block:
                break
            index += 1


def restore(lines, key, dest):
    cipher = AESGCM(key)
    dest.mkdir(mode=0o700)
    tmp = dest / "snapshot.part"
    finished = False
    index = 0
    try:
        with tmp.open("xb") as out:
            for line in lines:
                if MARKER not in line:
                    continue
                if finished:
                    raise ValueError("Trailing snapshot data")
                encoded = line.partition(MARKER)[2].strip()
                frame = base64.b64decode(encoded, validate=True)
                data = cipher.decrypt(index.to_bytes(12, "big"), frame, None)
                finished = not data
                index += 1
                out.write(data)
            if not finished or not out.tell():
                raise ValueError("Incomplete snapshot")
        tmp.rename(dest / "otelop.duckdb")
        (dest / "done").touch()
    finally:
        tmp.unlink(missing_ok=True)


if __name__ == "__main__":
    snapshot(Path.home() / "urdr-results", bytes.fromhex(os.environ["SNAPSHOT_KEY"]))
