"""Run single-symbol recovery trials and write one CSV row per trial."""

import argparse
import csv
from pathlib import Path
import statistics
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
# Name, pending messages per instrument, drop every Nth update, delay on client 0.
CASES = [
    ("baseline", 256, 0, 0),
    ("periodic_loss", 256, 50, 0),
    ("blackout", 256, 1, 0),
    ("slow_256", 256, 0, 5),
    ("slow_4", 4, 0, 5),
]


def trial(binary, case, run, transport, window=0, *, config=None, duration=3,
          flags=(), detail=False):
    name, limit, drop, delay = case
    cmd = [binary, "--inprocess_config", config or ROOT / "docs/bench_configs/fanout_1x100_1k.json",
           "--measure_fanout", "--clients", "4", "--warmup_sec", "1", "--duration_sec", str(duration),
           "--queue_limit_per_instrument", str(limit), "--drop_every_n", str(drop),
           "--incremental_processing_delay_ms", str(delay), "--slow_clients", "1" if delay else "0"]
    if window:
        cmd.extend(["--max_inflight", str(window)])
    if transport == "loopback":
        cmd.append("--loopback")
    output = subprocess.check_output([*cmd, *flags], text=True, timeout=duration + 30)
    fields = {}
    ages = []
    for line in output.splitlines():
        key, *tokens = line.split()
        values = dict(t.split("=", 1) for t in tokens if "=" in t)
        if key == "book_age_ns":
            if int(values["unavailable_ns"]):
                raise ValueError(f"missing initial state or disconnect in {name}")
            ages.append(int(values["mean"]))
        fields[key] = values

    resources = fields["resources"]
    if (int(resources["payload_bytes"]) < int(resources["snapshot_bytes"])
            or int(resources["payload_bytes"]) == 0 or float(resources["cpu_ms"]) <= 0):
        raise ValueError(f"invalid resource counters in {name}")
    coverage = fields["fanout"]
    counters = fields["client_counters"]
    server = fields["server_counters_delta"]
    width = fields["delivery_window_ns"]
    if (len(ages) != 4 or int(counters["errors"]) or int(counters["peak_connected"]) != 4
            or int(coverage["complete"]) != int(width["samples"])
            or int(coverage["generated"]) != sum(int(coverage[k]) for k in ("complete", "partial", "unseen"))):
        raise ValueError(f"inconsistent {name} trial\n{output}")
    if name == "blackout" and (int(counters["delivered"]) or not int(counters["resyncs"])):
        raise ValueError("blackout did not exercise recovery")
    row = dict(run=run, case=name, transport=transport, max_inflight=window, queue=limit, drop_every_n=drop,
                client0_delay_ms=delay, wall_ms=resources["wall_ms"], cpu_ms=resources["cpu_ms"],
                payload_bytes=resources["payload_bytes"], snapshot_bytes=resources["snapshot_bytes"],
                loopback_tx_bytes=resources.get("loopback_tx_bytes", ""),
                **coverage, client0_age_ns=ages[0], other_median_age_ns=statistics.median(ages[1:]),
                window_p99_ns=width.get("p99", ""), snapshot_samples=fields["snapshot_latency_ns"]["samples"],
                **counters, **server)
    if detail:
        row.update(fields["recovery"])
        for metric in ("source_scheduling_delay_ns", "applied_scheduling_delay_ns", "incremental_latency_ns",
                       "snapshot_latency_ns", "callback_ns",
                       "scheduled_to_completed_ns", "snapshot_apply_ns", "incremental_apply_ns"):
            for key in ("samples", "p50", "p99", "max", "overflow_samples"):
                row[f"{metric}_{key}"] = fields[metric].get(key, "")
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "build/mdd_loadtest")
    parser.add_argument("--transport", choices=("inprocess", "loopback", "both"), default="inprocess")
    parser.add_argument("--windows", action="store_true",
                        help="compare 0, 1, 4 and 16 unacknowledged deliveries with one delayed reader")
    args = parser.parse_args()
    modes = ["inprocess", "loopback"] if args.transport == "both" else [args.transport]
    writer = None
    scenarios = [(case, 0) for case in CASES]
    if args.windows:
        scenarios = [(case, window) for case in CASES if case[0].startswith("slow_")
                     for window in (0, 1, 4, 16)]
    for i in range(len(scenarios)):
        # Each case occupies each position once.
        for j, (case, window) in enumerate(scenarios[i:] + scenarios[:i]):
            for mode in (modes if (i + j) % 2 == 0 else reversed(modes)):
                row = trial(args.binary.resolve(), case, i + 1, mode, window)
                if writer is None:
                    writer = csv.DictWriter(sys.stdout, fieldnames=row, lineterminator="\n")
                    writer.writeheader()
                writer.writerow(row)
                sys.stdout.flush()


if __name__ == "__main__":
    main()
