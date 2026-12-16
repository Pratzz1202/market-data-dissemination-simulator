"""Validate the fixed Linux recovery matrix and print paired medians as CSV."""
import argparse
import csv
from itertools import product
from math import isclose, isfinite
from pathlib import Path
from statistics import median
import sys

COSTS = {"incremental_only": (0, 0), "linear": (0, 1000), "equal": (5, 0)}
CELLS = list(product(("loopback", "netem"), ("1", "4"), ("1", "4"), COSTS))
SEEDS = (123, 124, 125)
POLICIES = ("reset", "conflate")


def validate(row, seed, policy):
    delay, per_level = COSTS[row["snapshot_cost"]]
    run = seed - 122
    expected = dict(run=run, position=1 + ((run - 1 + POLICIES.index(policy)) % 2),
                    levels_per_side=250, duration=30, multiplier=5, client0_delay_ms=5,
                    snapshot_delay_ms=delay, snapshot_ns_per_level=per_level,
                    transport="loopback", checksums=1, drop_every_n=0, errors=0,
                    peak_connected=4, clock_anomalies=0, offered_rate_ok=1)
    for key, value in expected.items():
        if row[key] != str(value):
            raise ValueError(f"{key}: expected {value}, got {row[key]}")
    generated = int(row["generated"])
    counts = [int(row[k]) for k in ("complete", "partial", "unseen")]
    if min(counts) < 0 or sum(counts) != generated or abs(generated - 30000) > 300:
        raise ValueError("inconsistent source counts or unmatched rate")
    if generated != int(row["source_scheduling_delay_ns_samples"]):
        raise ValueError("inconsistent source timing count")
    if not isclose(counts[0] / generated, float(row["all_applied_fraction"])):
        raise ValueError("inconsistent event coverage")
    for key in ("wall_ms", "payload_bytes", "loopback_tx_bytes", "cpu_ms"):
        value = float(row[key])
        if not isfinite(value) or value <= 0:
            raise ValueError(f"invalid {key}")
    merges = int(row["conflated_frames"])
    if merges < 0 or (merges > 0) != (policy == "conflate"):
        raise ValueError("unexpected conflation activity")
    samples = int(row["snapshot_samples"])
    if samples < 0 or samples != int(row["snapshot_latency_ns_samples"]):
        raise ValueError("inconsistent snapshot counts")
    values = [row[f"snapshot_latency_ns_{k}"] for k in ("p50", "p99", "max")]
    if samples:
        p50, p99, maximum = map(int, values)
        if not 0 <= p50 <= p99 <= maximum:
            raise ValueError("invalid snapshot quantiles")
    elif any(values):
        raise ValueError("snapshot quantiles without samples")


def read_trials(paths):
    index = {}
    for path in paths:
        with path.open(newline="") as data:
            for line, row in enumerate(csv.DictReader(data), 2):
                key = (row["network"], row["queue"], row["max_inflight"],
                       row["snapshot_cost"], int(row["seed"]), row["case"])
                if key in index:
                    raise ValueError(f"duplicate trial {key}")
                try:
                    validate(row, *key[-2:])
                except (KeyError, ValueError) as error:
                    raise ValueError(f"{path}:{line}: {error}") from error
                index[key] = row
    expected = {cell + (seed, policy) for cell, seed, policy in product(CELLS, SEEDS, POLICIES)}
    if index.keys() != expected:
        raise ValueError(f"missing {expected - index.keys()}, extra {index.keys() - expected}")
    return index


def compare(reset, conflate):
    def percent(key):
        base = float(reset[key]) / float(reset["wall_ms"])
        rate = float(conflate[key]) / float(conflate["wall_ms"])
        return 100 * (rate / base - 1)

    a, b = (int(r["client0_age_ns"]) for r in (reset, conflate))
    coverage = float(conflate["all_applied_fraction"]) - float(reset["all_applied_fraction"])
    return dict(reset_age_ms=a / 1e6, conflate_age_ms=b / 1e6, age_change_ms=(b - a) / 1e6,
                payload_pct=percent("payload_bytes"), traffic_pct=percent("loopback_tx_bytes"),
                cpu_pct=percent("cpu_ms"), coverage_change_pp=100 * coverage)


def summarize(index):
    for cell in CELLS:
        pairs = []
        for seed in SEEDS:
            reset, conflate = (index[cell + (seed, mode)] for mode in POLICIES)
            pairs.append(compare(reset, conflate))
        result = dict(zip(("network", "queue", "window", "snapshot_cost"), cell))
        for metric in pairs[0]:
            result[metric] = round(median(pair[metric] for pair in pairs), 4)
        ages = [pair["age_change_ms"] for pair in pairs]
        yield dict(result, age_min_ms=min(ages), age_max_ms=max(ages))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trials", type=Path, nargs="+")
    args = parser.parse_args()
    rows = list(summarize(read_trials(args.trials)))
    writer = csv.DictWriter(sys.stdout, fieldnames=rows[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
