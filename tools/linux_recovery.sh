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
  test "$(wc -l < "$out/$profile.csv")" -eq 7
done
