# Measuring recovery cost

Start with the [Release build](../README.md#build-and-reproduce). Use a dedicated
host for comparisons and record the revision, OS, CPU, compiler and library versions.
Run one process at a time. Keep the original [Linux TCP study](resources.md)
separate from new runs because the generator and instrumented wire messages changed.

## One run

~~~sh
./build/mdd_loadtest --inprocess_config docs/bench_configs/burst_checked.json \
  --clients 4 --slow_clients 1 --incremental_processing_delay_ms 5 \
  --queue_limit_per_instrument 4 --max_inflight 4 --duration_sec 30 \
  --measure_fanout --stall_timeout_ms 1000
~~~

Add `--loopback` to measure TCP on one machine. The default transport is
in-process gRPC. Set `--conflate` and `--max_ack_delay_ms 5` in **separate**
runs first. Queue policy, delivery credit and receipt batching are independent
controls. See the [wire rules](protocol.md#conflation-on-overflow).

The example schedules 1,000 updates/s on average. Each 200 ms cycle spends
20 ms at 5,000/s and 180 ms at 5,000/9 updates per second. That gives 100 events
in each phase. For burst multiplier m and duty d (parts per million divided by
one million), the baseline rate is R(1 − md)/(1 − d). The scheduler computes
each deadline from the event index using integer arithmetic, including cycles
with fractional event counts. A duty times multiplier of one leaves a silent
baseline. An omitted rate inherits the default. Explicit zero sends heartbeats
only. Burst timing uses no random numbers from the book generator.
Unknown JSON fields are rejected so misspelled options cannot silently
change a trial.

## Run paired experiments

~~~sh
./build/mdd_snapshot_bench > build/rebuild.csv
python3 tools/cost_study.py --experiment cost --windows 1 --multipliers 5 \
  --depths 40 250 1000 --duration 30 --repeats 3 > build/cost.csv
python3 tools/cost_study.py --experiment conflation --checksums --queues 1 4 --windows 1 4 \
  --depths 250 --multipliers 5 --duration 30 --repeats 4 > build/conflation.csv
python3 tools/cost_study.py --experiment ack --checksums --windows 4 \
  --depths 250 --multipliers 5 --duration 30 --repeats 4 > build/ack.csv
~~~

For conflation, each queue/window combination is tested under all three cost
assumptions by default. Use `--snapshot-costs equal` for equal delays alone.
Each row labels cost, queue, window, transport, network, seed and run order.
Snapshot latency percentiles include injected delay. The separate snapshot
apply percentiles measure the local validation and rebuild only. Empty
percentiles mean no samples.

The driver rotates policy order across repetitions and pairs seeds within
a repetition. Add `--transport loopback` on Linux to collect interface bytes.
Set `--multipliers 1 3 5 8` for matched-load controls. Check `offered_rate_ok`
and report outliers before comparing runs. The 1% rate check uses the requested
duration. Source generation, applied events and book age use a common half-open
timestamp interval. Queueing or scheduling delays can still change the event
count. CPU and traffic rates use actual elapsed wall time, including timer
wakeup delays.

| Cost case | Extra delay on slow reader's incrementals | Extra delay on its snapshots |
|---|---:|---:|
| incremental_only | 5 ms | 0 |
| equal | 5 ms | 5 ms |
| linear | 5 ms | 1 μs per received bid or ask level |

All modes perform real book work. The injected costs are sensitivity tests.
Configured depth seeds the book. Actual snapshot depth changes as prices move.
The separate rebuild benchmark times 2,000 replacements of an already decoded,
fixed-depth image after 100 warmups. It excludes validation, transport and parsing.
Live apply histograms include validation and any enabled CRC checks.

## Replicate on Linux

From a Release build on an isolated Linux runner, run
~~~sh
bash tools/linux_recovery.sh 1 4 equal build/linux-q1-w4-equal
~~~

Arguments are queue slots, outstanding delivery limit, snapshot cost and
output directory. The runner requires sudo, iproute2 and the sch_netem
module. It creates a disposable network namespace, enables its loopback
device, and runs the workload as the invoking user. Baseline TCP runs first.
The second profile adds 1 ms delay, 200 μs jitter and 0.1% random packet
loss on that namespace's loopback device. Both directions cross this device.
The profiles share a host and run in fixed order. The simulation seed
controls book generation, not the kernel's random packet process.

The [manual Linux workflow](../.github/workflows/linux-recovery.yml) crosses
queue and window sizes 1 and 4 with all three
snapshot costs. Each runner compares reset and conflation for both profiles,
with seeds 123–125. Compute paired differences within a runner. Different
queue/window/cost combinations can run on different hosts, so comparisons
across cells are exploratory. Netem controls transport conditions on one
machine. It cannot establish physical-NIC or multicast behavior.

## Read the results

- **Source scheduling delay** samples generated events before drops, once each,
  in single-source fanout mode. It includes time to mutate the book. The server
  measures lateness against its steady deadline and subtracts it from the wall
  timestamp for that event. This avoids accumulated wall-clock drift. The
  applied-only scheduling distribution weights each successful delivery.
- **Incremental and snapshot latency** run from the source timestamp to local
  application, including injected delay. The callback histogram measures the
  incremental handler on the steady clock. Scheduled-to-completed time ends
  after callbacks. Legacy messages without a deadline omit schedule metrics.
  Cross-host wall timestamps require independently verified clock alignment.
- **Book age** integrates time since the source timestamp of the most recently
  applied state. A snapshot or batch refreshes it. **Event coverage** counts only
  individual source transitions received and applied by all four clients during
  the interval. A reader requiring every transition cannot recover missing history
  from a snapshot. Coverage is not a proof that the book is correct.
- **Payload** counts successful server writes in serialized message bytes.
  Receipt counts measure successful client writes. Loopback counters include
  framing, both directions and unrelated traffic. CPU covers the local process.
- **Memory** for each histogram is fixed before warmup. Quantiles use the lower
  edge of the nearest-rank bucket, exact through 2,047 ns and within 0.1% for
  positive in-range values. Samples above 60 s enter the last bucket. Min, max
  and overflow count remain exact. An overflowed percentile is censored.
  Optional fanout traces and their sequence index still grow with events.
  Omit `--measure_fanout` for latency-only memory tests.

## Diagnose a quiet instrument

For a local source, set `--stall_timeout_ms` above the 250 ms heartbeat
interval. For a separate server, also pass
`--server_metrics_endpoint http://host:8081/metrics`. The monitor uses
one scrape per round across subscriptions, then waits 50 ms. Scrapes add
overhead. The stream-wide [read timeout](protocol.md#when-a-stream-goes-silent)
operates independently.

| Observation | Meaning at the sample time |
| --- | --- |
| `ACTIVE` | Recent publisher and reader progress |
| `IDLE` | Zero configured update rate with recent reader progress |
| `CLIENT_CALLBACK_BLOCKED` | A callback exceeded the threshold |
| `INSTRUMENT_STALL` | The publisher loop has not advanced |
| `DOWNSTREAM_CONGESTION` | A write stalled, or a stale reader has queued data or no remaining credit |
| `UNKNOWN` | Insufficient evidence, including a failed scrape |

The load tester exits with status 2 if a subscription is rejected or a
client never receives a server hello. Zero incrementals alone can be
legitimate during a blackout or on an idle feed. Missing or malformed
remote counters invalidate the scrape. If a counter decreases between
samples, the tool reports absolute totals and omits deltas.

[Linux results and raw data](linux-recovery/README.md) · [Local pilot](pilot/README.md)
