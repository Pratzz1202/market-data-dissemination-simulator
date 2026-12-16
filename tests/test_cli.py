"""Exercise the process exit contract. No external service is needed."""
import socket
import subprocess
import sys

# A bound, non-listening port cannot be occupied by a competing server.
with socket.socket() as reserved:
    reserved.bind(("127.0.0.1", 0))
    host = f"127.0.0.1:{reserved.getsockname()[1]}"
    command = [sys.argv[1], "--host", host, "--subscribe", "BTC-USD", "--no_reconnect"]
    for extra, data in [([], b""), (["--duration_sec", "1"], b""),
                        (["--read_timeout_ms", "0", "--connect_timeout_ms", "250"], b""),
                        (["--interactive"], b"quit\n")]:
        result = subprocess.run(command + extra, input=data, capture_output=True, timeout=5)
        if result.returncode != 2 or not result.stderr:
            raise AssertionError((extra, result.returncode, result.stdout, result.stderr))
