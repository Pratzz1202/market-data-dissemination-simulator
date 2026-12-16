"""Paired recovery-policy trials. Write raw observations in execution order."""
import argparse
import csv
import json
from pathlib import Path
import sys
import tempfile

from recovery_study import ROOT, trial


COSTS = {
    "incremental_only": [],
    "equal": ["--snapshot_processing_delay_ms", "5"],
    "linear": ["--snapshot_ns_per_level", "1000"],
}


def variants(experiment, costs):
    if experiment == "cost":
        return [[(cost, cost, COSTS[cost]) for cost in costs]]
    if experiment == "conflation":
        return [[("reset", cost, COSTS[cost]),
                 ("conflate", cost, [*COSTS[cost], "--conflate"])] for cost in costs]
    return [[("per_frame", cost, COSTS[cost])] + [
        (f"ack_{ms}ms", cost, [*COSTS[cost], "--max_ack_delay_ms", str(ms)])
        for ms in (1, 5, 20)] for cost in costs]


def run_group(args, writer, group, config, depth, multiplier, queue, window):
    for rep in range(args.repeats):
        # Keep baseline and treatment adjacent and alternate their order.
        start = rep % len(group)
        for position, (name, cost, flags) in enumerate(group[start:] + group[:start], 1):
            seed = args.seed + rep
            row = trial(args.binary.resolve(), (name, queue, 0, 5), rep + 1,
                        args.transport, window, config=config, duration=args.duration,
                        flags=["--seed", str(seed), *flags], detail=True)
            row.update(seed=seed, levels_per_side=depth, multiplier=multiplier,
                       duration=args.duration, checksums=int(args.checksums),
                       snapshot_cost=cost, snapshot_delay_ms=5 if cost == "equal" else 0,
                       snapshot_ns_per_level=1000 if cost == "linear" else 0,
                       position=position, network=args.network)
            generated = int(row["generated"])
            if not generated or int(row["clock_anomalies"]):
                raise ValueError(f"invalid timing or empty run: {row}")
            row["all_applied_fraction"] = int(row["complete"]) / generated
            # Preserve the nominal count check, even for smoke tests. The measured
            # wall interval can extend into the next high-rate part of a burst.
            row["observed_rate_hz"] = generated * 1000 / float(row["wall_ms"])
            row["offered_rate_ok"] = int(abs(generated - 1000 * args.duration) <= 10 * args.duration)
            if writer is None:
                writer = csv.DictWriter(sys.stdout, fieldnames=row, lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)
            sys.stdout.flush()
    return writer


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "build/mdd_loadtest")
    parser.add_argument("--experiment", choices=("cost", "conflation", "ack"), default="cost")
    parser.add_argument("--transport", choices=("inprocess", "loopback"), default="inprocess")
    parser.add_argument("--depths", type=int, nargs="+", default=[40, 250, 1000])
    parser.add_argument("--multipliers", type=int, nargs="+", default=[1, 5])
    parser.add_argument("--windows", type=int, nargs="+")
    parser.add_argument("--queues", type=int, nargs="+")
    parser.add_argument("--snapshot-costs", nargs="+", choices=tuple(COSTS))
    parser.add_argument("--network", choices=("inprocess", "loopback", "netem"),
                        help="Label for externally configured network conditions")
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--seed", type=int, default=123)
    parser.add_argument("--checksums", action="store_true")
    args = parser.parse_args()
    queues = args.queues or ([1, 4] if args.experiment == "conflation" else [4])
    windows = args.windows or {"cost": [1, 4, 16], "ack": [4, 16, 32],
                               "conflation": [1, 4]}[args.experiment]
    costs = args.snapshot_costs or (["incremental_only"] if args.experiment == "ack" else list(COSTS))
    args.network = args.network or args.transport
    if (args.network == "inprocess") != (args.transport == "inprocess"):
        parser.error("network label conflicts with transport")
    if min(queues) < 1:
        parser.error("queues must be positive")
    for axis in (queues, costs, windows, args.depths, args.multipliers):
        if len(set(axis)) != len(axis):
            parser.error("duplicate experiment condition")
    if not 0 <= args.seed <= 2**64 - args.repeats:
        parser.error("seed range exceeds uint64")
    if min(args.multipliers) < 1 or max(args.multipliers) > 10:
        parser.error("a 10% duty cycle requires multipliers from 1 to 10")
    if min(args.duration, args.repeats, *args.depths) < 1 or min(windows) < 0:
        parser.error("invalid duration, repeats, depth or window")
    if args.experiment == "ack" and min(windows) < 4:
        parser.error("ACK batching requires at least four credits to differ from per-frame ACKs")
    config = json.loads((ROOT / "docs/bench_configs/fanout_1x100_1k.json").read_text())
    instrument = config["instruments"][0]
    if args.checksums:
        instrument.update(checksumEveryN=100, checksumDepth=10)
    groups = variants(args.experiment, costs)
    writer = None
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "profile.json"
        for depth in args.depths:
            for multiplier in args.multipliers:
                instrument.update(levelsPerSide=depth, burstMultiplier=multiplier,
                                  burstPeriodMs=200, burstDutyPpm=100000)
                path.write_text(json.dumps(config))
                for queue in queues:
                    for window in windows:
                        for group in groups:
                            writer = run_group(args, writer, group, path, depth,
                                               multiplier, queue, window)


if __name__ == "__main__":
    main()
