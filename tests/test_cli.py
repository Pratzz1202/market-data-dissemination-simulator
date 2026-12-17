"""Exercise the process exit contract. No external service is needed."""
import socket
import subprocess
import sys
from pathlib import Path

for binary, args in [(sys.argv[2], ["--instrument", "X", "--instrument", "X"]),
                     (sys.argv[1], ["--subscribe", "--quiet"]),
                     (sys.argv[2], ["--clients", "-1"]),
                     (sys.argv[2], ["--clients", "3junk"]),
                     (sys.argv[2], ["--clients", "4294967296"])]:
    result = subprocess.run([binary, *args], capture_output=True, timeout=5)
    if result.returncode != 1 or args[0].encode() not in result.stderr:
        raise AssertionError((args, result.returncode, result.stderr))

config = Path(__file__).resolve().parents[1] / "instruments.json"
result = subprocess.run([sys.argv[2], "--inprocess_config", config, "--instrument", "UNKNOWN",
                         "--clients", "1", "--duration_sec", "1"], capture_output=True, timeout=5)
if result.returncode != 2 or b"rejected a subscription" not in result.stderr:
    raise AssertionError((result.returncode, result.stderr))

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

    result = subprocess.run([sys.argv[2], "--host", host, "--clients", "1", "--warmup_sec", "0",
                             "--duration_sec", "1", "--instrument", "BTC-USD"],
                            capture_output=True, timeout=5)
    if result.returncode != 2 or b"server hello" not in result.stderr:
        raise AssertionError((result.returncode, result.stdout, result.stderr))
