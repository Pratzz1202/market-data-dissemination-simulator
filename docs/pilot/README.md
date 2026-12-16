# Recovery pilot on macOS

These are single observations for checking the experiment, not estimates of
typical exchange performance. One trial per condition cannot quantify
variation. Compilation, analysis and other tests overlapped some burst runs.
The CPU numbers in particular need replication on a dedicated machine.
The [Linux TCP and netem runs](../linux-recovery/README.md) are reported separately.

Four local in-process gRPC clients shared one synthetic instrument, a
four-slot queue and a seed of 123. One client incurred 5 ms per incremental.
Each run had one second of warmup and 30 seconds of measurement. The burst
schedule targeted 1,000 updates/s, with 5,000/s for the first 20 ms of each
200 ms cycle. Apple Silicon, macOS 26.4.1, Apple Clang 21, gRPC 1.80.0,
Protobuf 34.1, Release. These are development measurements taken while
adding the features. Later changes added a histogram storage check and
bounded repeated checksum failures.

## Snapshot cost

[Raw burst trials](burst-cost.csv) used one outstanding delivery. The
linear case adds 1 μs per actual level. The equal case adds 5 ms per
snapshot. The control adds no snapshot delay.

| Initial levels per side | Control age | Equal age | Linear age | Control coverage | Equal coverage | Linear coverage |
|---:|---:|---:|---:|---:|---:|---:|
| 40 | 7.14 ms | 12.46 ms | 7.23 ms | 15.58% | 5.43% | 15.59% |
| 250 | 7.21 ms | 12.60 ms | 7.76 ms | 15.45% | 5.29% | 15.02% |
| 1,000 | 7.22 ms | 12.48 ms | 8.89 ms | 15.56% | 5.49% | 11.98% |

Age is the slow reader's time-weighted mean. Coverage is the percentage
of generated events individually applied by all four clients. In this
pilot the equal-cost assumption materially changed both. The [fixed-depth
rebuild benchmark](rebuild.csv) measured median costs of 2.62, 17.28 and
72.58 μs. Five milliseconds of artificial work is a stress case, far
above these local reconstruction times.

The [periodic control](periodic.csv) used 40 starting levels per side and
a steady 1,000 updates/s. The incremental-only, equal and linear cases
gave mean ages of 5.40, 11.21 and 5.51 ms. In the equal case, no individual
update reached all four readers within the window. Snapshots still refreshed
the book. These in-process values cannot be used to revise the historical
TCP result without repeating the experiment over TCP.

## Queue policies

[Conflation](conflation.csv) and [receipt batching](ack.csv) used 250
initial levels per side, a four-message delivery window, top-ten checksums
every 100 events, and no injected snapshot cost. Each experiment has
its own control.

- With no injected snapshot delay and four FIFO slots, tail-only conflation reduced serialized server payload from 585.8 to 190.4 kB/s.
  It also raised slow-reader age from 11.80 to 34.10 ms. The slow client
  processed batches, yet zero individual source transitions were counted
  as complete across all four readers. A batch conveys final state only.
  Reset replaces the entire queued backlog, while a merged tail can still
  wait behind three older slots. This pilot cannot isolate those effects
  or predict the outcome with one slot and equal snapshot cost.
- Increasing the batching delay from zero to 5 ms reduced written receipts
  from 94,360 to 50,082. This is an application message count. Measuring
  network bytes requires a separate transport run.

The [latency-only run](latency.txt) used one client and 10,000 updates/s
for 60 seconds without fanout tracing. Two queue resets occurred. The
fixed byte count covers the latency buffers and excludes gRPC, book state,
the optional traces and all other allocations.

## Reproduction

Run from the repository root after the [Release build](../../README.md#build-and-reproduce).

~~~sh
python3 tools/cost_study.py --depths 40 250 1000 --multipliers 5 --windows 1 --repeats 1 > build/burst-cost.csv
python3 tools/cost_study.py --depths 40 --multipliers 1 --windows 1 --repeats 1 > build/periodic.csv
for mode in conflation ack; do
  python3 tools/cost_study.py --experiment "$mode" --checksums --depths 250 --queues 4 --snapshot-costs incremental_only \
    --multipliers 5 --windows 4 --repeats 1 > "build/$mode.csv"
done
./build/mdd_snapshot_bench > build/rebuild.csv
python3 - <<'PY'
import json
from pathlib import Path
config = json.loads(Path('docs/bench_configs/fanout_1x100_1k.json').read_text())
config['instruments'][0]['updatesPerSec'] = 10000
Path('build/fast.json').write_text(json.dumps(config))
PY
./build/mdd_loadtest --inprocess_config build/fast.json --clients 1 --duration_sec 60
~~~

A preliminary run was discarded after the previous clock conversion produced
26 negative scheduling observations. The scheduler now measures lateness
using a steady clock. The retained rows report zero clock anomalies.
See [measurement definitions and replicated sweeps](../experiments.md).
