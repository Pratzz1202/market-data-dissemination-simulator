"""A valid MDD2 footer cannot establish whether the recorded book is correct."""
from pathlib import Path
import struct
import subprocess
import sys
import tempfile

replay, protoc, schema = sys.argv[1:]


def crc32c(data):
    crc = 0xffffffff
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82f63b78 if crc & 1 else 0)
    return crc ^ 0xffffffff


def frame(text):
    event = subprocess.run([protoc, "--encode=mdd.RecordedEvent", "mdd.proto"],
                           cwd=schema, input=text.encode(), capture_output=True, check=True)
    return struct.pack("<I", len(event.stdout)) + event.stdout


def check(events, expected):
    data = b"".join(events)
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "feed.record"
        path.write_bytes(b"MDD2" + data + struct.pack("<IQI", 0, len(events), crc32c(data)))
        result = subprocess.run([replay, "--strict", "--record_path", path], capture_output=True)
        if result.returncode != expected or (expected and b"checksum" not in result.stderr):
            raise AssertionError((result.returncode, result.stdout, result.stderr))


# One bid followed by the book separator. An update changes only its size.
base = 'snapshot { instrument_id:"X" bids { price:100 size:1 } '
delta = ('incremental { instrument_id:"X" seq:1 updates { side:SIDE_BID '
         'op:DELTA_OP_UPSERT price:100 size:2 } ')
before, after = (crc32c(struct.pack("<QQQQ", 100, size, 0, 0)) for size in (1, 2))
snapshot = frame(base + f"checksum_depth:1 book_crc32c:{before} }}")
check([snapshot, frame(delta + f"checksum_depth:1 book_crc32c:{after} }}")], 0)
check([frame(base + "}"), frame(delta + "}")], 0)
check([frame(base + f"checksum_depth:1 book_crc32c:{after} }}")], 2)
check([snapshot, frame(delta + f"checksum_depth:1 book_crc32c:{before} }}")], 2)
check([snapshot, frame(delta + "checksum_depth:1 }")], 2)
check([frame(base + "book_crc32c:0 }")], 2)
