# What does a fresher book cost?

The [original experiment](benchmarks.md) counted snapshots but left their
cost open. This follow-up at [f422cad](https://github.com/Pratzz1202/market-data-dissemination-simulator/commit/f422cad)
adds process CPU time, serialized server bytes and a localhost TCP transport.

These three-second trials delayed incrementals only. The
[Linux recovery study](linux-recovery/README.md) measures how the results
change when snapshots also incur processing delays.

## What changed with TCP?

On a Linux runner, the same delayed reader went from 133.68 ms to
7.80 ms mean book age when the in-process queue shrank from 256 to
four slots. Over localhost TCP it stayed about **two seconds** behind
with either queue. There were zero application queue overflows in
all ten delayed TCP runs. The server kept writing while the reader
worked through earlier messages.

Each row is the median of five runs. Client 0 has the 5 ms delay in
both slow-reader cases. CPU is expressed as a percentage of one core.
Traffic is in decimal kB/s.

| Host and transport | Queue | Reader age (ms) | All four applied | CPU | Payload | Of which snapshots | Loopback traffic |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS in-process | 256 | 139.73 | 15.24% | 20.59% | 136.5 | 2.4 | — |
| macOS in-process | 4 | 8.06 | 15.85% | 20.40% | 252.0 | 120.6 | — |
| Linux in-process | 256 | 133.68 | 18.63% | 12.55% | 138.2 | 1.8 | — |
| Linux in-process | 4 | 7.80 | 19.30% | 13.59% | 231.7 | 95.4 | — |
| Linux TCP | 256 | 2,004.63 | 0% | 32.06% | 170.6 | 0 | 525.6 |
| Linux TCP | 4 | 2,007.12 | 0% | 30.96% | 170.6 | 0 | 532.3 |

**Zero coverage needs context.** The delayed TCP reader was still
applying updates from the one-second warmup during measurement. No
sequence generated inside the three-second window reached all four
readers before it ended. The two-second age reflects a growing backlog.
A longer run could reach transport flow control and change the outcome.

For the shorter in-process queue, CPU rose in all five Linux pairs but
only three of five macOS pairs. The increase in snapshot traffic was
consistent. A direct CPU comparison between operating systems would also
mix hardware, scheduler and library differences.

[macOS rows](mac-resources.csv) use ARM64 macOS 26.4.1, Apple Clang 21,
gRPC 1.80.0 and Protobuf 34.1. [Linux rows](linux-resources.csv) come
from the [paired run](https://github.com/Pratzz1202/market-data-dissemination-simulator/actions/runs/49172682451)
on x86-64 Linux, GCC 15.2, gRPC 1.51.1 and Protobuf 3.21.12.
Each file includes baseline, periodic loss and blackout controls.

## Does limiting outstanding deliveries help?

The [second Linux run](https://github.com/Pratzz1202/market-data-dissemination-simulator/actions/runs/49173460729)
at [0eda9d5](https://github.com/Pratzz1202/market-data-dissemination-simulator/commit/0eda9d5)
repeated the delayed-reader case on TCP with four delivery limits and
two queue sizes. Each of the eight combinations ran eight times, once
in each position. All four clients used the same limit. Compare rows
within this run because the hosted runner can differ between runs.

| Queue | Max outstanding | Reader age (ms) | Other readers (ms) | All four applied | CPU | Payload (kB/s) | Loopback (kB/s) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 | Off | 2,004.68 | 0.575 | 0% | 21.49% | 170.6 | 550.4 |
| 256 | 1 | 129.37 | 0.581 | 18.20% | 41.72% | 147.6 | 968.1 |
| 256 | 4 | 143.60 | 0.580 | 18.73% | 40.58% | 147.8 | 964.3 |
| 256 | 16 | 207.08 | 0.578 | 18.77% | 40.31% | 147.8 | 964.2 |
| 4 | Off | 2,004.70 | 0.575 | 0% | 21.51% | 170.6 | 551.3 |
| 4 | 1 | 3.23 | 0.577 | 16.63% | 42.95% | 247.5 | 1,105.7 |
| 4 | 4 | 12.90 | 0.578 | 19.45% | 42.33% | 244.7 | 1,085.3 |
| 4 | 16 | 43.02 | 0.580 | 19.47% | 42.38% | 243.4 | 1,076.3 |

[All 64 trials](tcp-windows.csv) used the same three-second measurement
window. With four queue slots and four outstanding deliveries the delayed
reader's mean age ranged from 12.85 to 12.95 ms. Its peers stayed below
one millisecond in the median. The cost was nearly twice the process CPU
and aggregate traffic of the four-slot run without acknowledgements.

The one-message limit produced the freshest book but lower event coverage.
A reset can skip many events, and only incrementals incur the artificial
5 ms delay. A mean age below 5 ms is therefore possible. A consumer
that must process every event would need a different recovery policy
and sufficient sustained processing capacity. The limit stays off by
default. The [protocol](protocol.md#limiting-outstanding-deliveries)
explains why the publisher can replace more stale data when it is on.

## Method

Use the same five conditions, four clients and 1,000 updates per second.
A delayed client spends 5 ms on each incremental. It processes snapshots
without this extra delay. Each trial gets one second of warmup and three
seconds of measurement. The first study uses five repetitions and the second uses eight.
Compute a rate or percentage for each trial first, then take the median across repetitions.
Each row reports the mean age of client 0's last applied book and the
percentage of generated incrementals all four clients applied during the
measurement window.

- **CPU** is 100 times process CPU time divided by elapsed time. One busy
  core reads as 100%. This includes the server, all clients, gRPC and
  instrumentation. It cannot isolate the CPU cost of building a snapshot.
- **Payload** counts serialized [Protobuf message sizes](https://protobuf.dev/reference/cpp/api-docs/google.protobuf.message_lite/)
  after successful server writes. It includes envelopes and control replies.
  A buffered write can complete before a client applies the message.
- **Loopback traffic** uses the change in Linux
  [interface tx_bytes](https://docs.kernel.org/networking/statistics.html)
  on `lo`. This host-wide count includes both directions, protocol overhead
  and unrelated local traffic. All rates use decimal kB/s, or bytes per
  millisecond. Adding receive bytes would count loopback traffic twice.

## Reproduce the workload

Use the linked revisions for historical comparisons. The commands below
run the same conditions against the current code.

```sh
python3 tools/recovery_study.py --transport inprocess > build/local.csv
python3 tools/recovery_study.py --transport both > build/paired.csv
python3 tools/recovery_study.py --transport loopback --windows > build/windows.csv
```

The [script](../tools/recovery_study.py) alternates which transport runs
first within a pair. Both modes use one local server and a shared client
channel. Loopback binds an ephemeral port on 127.0.0.1. On systems without
Linux interface counters that CSV field stays empty. The
[manual workflow](../.github/workflows/study.yml) runs both modes and
archives the raw rows. Set its windows input to true for the 64-trial
TCP sweep. Ordinary CI runs shorter smoke checks.

## Scope

TCP preserves stream order. Skipping an update before publication tests
application recovery. Physical link congestion, multicast packet loss,
packet reordering and clock synchronization between hosts remain untested.
The measurements cover a small synthetic book on one machine at a time.
They do not establish a universally optimal queue size.
