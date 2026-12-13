# How much freshness does a shorter queue buy?

One client delayed each incremental by 5 ms while three kept reading.
Reducing the per-instrument queue limit from 256 to 4 lowered the delayed
reader's mean book age in all five comparisons. It also increased the
number of applied snapshots from a median of 10 to 436 in three seconds.
A consumer that needs every event would still miss most transitions.

## Original results at [8bb1f1a](https://github.com/Pratzz1202/market-data-dissemination-simulator/tree/8bb1f1a)

The [follow-up](resources.md) adds CPU and traffic measurements.
The original run below used the in-process transport only.

Each cell is the median of five runs. Ages and delivery windows are in
milliseconds. [Raw rows](recovery.csv) include all 25 runs.

| Condition | Client 0 age | Other clients' age | All four applied | p99 delivery window | Snapshot samples |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 0.633 | 0.610 | 99.97% | 0.135 | 0 |
| Skip every 50th | 0.658 | 0.648 | 95.91% | 0.127 | 240 |
| Skip every update | 124.964 | 124.974 | 0% | No samples | 48 |
| Delay client 0, limit 256 | 138.934 | 0.593 | 13.85% | 265.951 | 10 |
| Delay client 0, limit 4 | 8.294 | 0.603 | 14.66% | 16.644 | 436 |

- **Periodic loss.** Skipping 2% of source messages cost about 4% of
  complete deliveries. The next delta exposes the gap and cannot apply.
  Additional deltas can arrive while a repair is pending.
- **Complete incremental loss.** The 250 ms sequence checks kept snapshots
  moving. A client still spent roughly 125 ms on average behind the
  source in timestamp age. Latency percentiles for delivered incrementals
  would hide this interval entirely.
- **Slow reader.** Client 0's mean age ranged from 137.97 to 139.84 ms
  with 256 slots and 8.26 to 8.37 ms with four. The other readers' medians
  were similar. These short trials do not establish isolation under all
  workloads. The additional cost in bytes and CPU remains unmeasured.

## How the measurements work

[Age of information](https://arxiv.org/pdf/1506.08637) measures the time
since the newest applied information was generated. The client records
the server timestamp of each accepted snapshot or update. Between
applications, age increases by one nanosecond per nanosecond. Integrate
this line over the window, including silent time after the final update,
then divide by covered time. A warmup observation can establish the
initial state. Time without a baseline is reported separately. The study
rejects runs with any uncovered time. For each run, the other clients'
age is the median of their three time averages.

[Jasper, section 6](https://arxiv.org/pdf/2402.09527) measures the time
between the first and last receiver of a message. We measure that
difference at the client callbacks after applying the same sequence.
Only sequences applied by all clients enter the nearest-rank percentiles.
The [DBO paper](https://www.microsoft.com/en-us/research/wp-content/uploads/prod/2023/09/sigcomm23-final811.pdf)
also considers how a participant responds. This experiment measures
outbound delivery only. It has no order entry or response-time model.

The denominator is the change in the server's sequence counter across
the window. Count an incremental once as complete, partial or unseen,
according to how many clients applied it inside the window. A snapshot
never fills gaps in this count. Sequences near a boundary can arrive
outside the window. These are coverage numbers, not permanent loss rates.
The counters and timestamps are sampled in adjacent operations and can
differ by a few messages.

[Tyler Treat's discussion of messaging benchmarks](https://bravenewgeek.com/benchmarking-message-queue-latency/)
explains how test load can fall when the system slows down. Here the
source schedules ticks independently of client responses. If delayed,
it can catch up in bursts. The study records actual generated counts.
Instrumentation stores per-client traces until shutdown. Trace memory
grows with run length and event rate.

## Reproduce the workload

Build as in the [README](../README.md), then run from the repository root.

```sh
python3 tools/recovery_study.py > build/trials.csv
```

The [current script](../tools/recovery_study.py) includes resource counters
and rotates five conditions through five starting positions. Each trial starts a fresh server, uses seed 123,
warms up for one second and measures three seconds. The [source](bench_configs/fanout_1x100_1k.json)
targets 1,000 updates per second for one symbol with 40 initial levels
per side. The delay applies to incrementals only. All clients share an
in-process gRPC channel. Host scheduling and buffering affect results.

Measured on ARM64 macOS 26.4.1, Apple Clang 21, Release, gRPC 1.80.0
and Protobuf 34.1. The [measurement code](../tools/fanout.h) uses the
same host clock at both ends. Remote mode cannot enable these metrics.
Separate-host one-way latencies need independently verified clocks.
No hardware timestamping, packet multicast or physical link is involved.
