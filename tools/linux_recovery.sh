#!/usr/bin/env bash
# Run as a regular user with sudo access on a disposable Linux worker.
# Both profiles have their own loopback. Never modify the host qdisc.
set -euo pipefail
[[ $(uname -s) == Linux && $EUID -ne 0 ]] || { echo "Use an unprivileged Linux account" >&2; exit 1; }
queue=${1:?queue}
window=${2:?window}
cost=${3:?snapshot cost}
out=${4:?output directory}
mkdir -p "$out"
ns="mdd-$$"
run_as=$(id -un)
sudo ip netns add "$ns"
trap 'sudo ip netns delete "$ns"' EXIT
sudo ip -n "$ns" link set lo up
inside=(sudo ip netns exec "$ns")
{
  uname -srmo
  git rev-parse HEAD
  c++ --version
  pkg-config --modversion grpc++ protobuf
  lscpu
  tc -V
  sha256sum build/mdd_loadtest
} > "$out/environment.txt"
for profile in loopback netem; do
  if [[ $profile == netem ]]; then
    "${inside[@]}" tc qdisc add dev lo root netem delay 1ms 200us loss 0.1%
  fi
  "${inside[@]}" tc -s qdisc show dev lo > "$out/$profile-before.txt"
  "${inside[@]}" runuser -u "$run_as" -- python3 tools/cost_study.py \
     --transport loopback --network "$profile" --experiment conflation \
     --queues "$queue" --windows "$window" --snapshot-costs "$cost" \
     --depths 250 --multipliers 5 --repeats 3 --duration 30 --checksums \
     > "$out/$profile.csv"
  "${inside[@]}" tc -s qdisc show dev lo > "$out/$profile-after.txt"
done

# Keep both profiles on disk even when a run misses its target.
python3 - "$out" <<'CHECK'
import csv
from pathlib import Path
import sys

for profile in ("loopback", "netem"):
    with (Path(sys.argv[1]) / f"{profile}.csv").open(newline="") as data:
        rows = list(csv.DictReader(data))
    expected = [(str(seed), mode) for seed in (123, 124, 125) for mode in ("reset", "conflate")]
    if sorted((r["seed"], r["case"]) for r in rows) != sorted(expected):
        sys.exit(f"{profile}: missing or duplicate trial")
    for r in rows:
        if (r["generated"] != r["source_scheduling_delay_ns_samples"]
                or r["offered_rate_ok"] != "1" or r["errors"] != "0"
                or r["clock_anomalies"] != "0" or r["peak_connected"] != "4"):
            sys.exit(f"{profile}: check seed {r['seed']} policy {r['case']}")
CHECK
grep -Eq 'dropped [1-9][0-9]*,' "$out/netem-after.txt"
