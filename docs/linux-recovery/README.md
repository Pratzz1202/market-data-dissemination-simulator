# Queue recovery on Linux TCP

[Trials](trials.csv) · [Paired medians](summary.csv) · [Runner details](runners.csv) ·
[Workflow run](https://github.com/Pratzz1202/market-data-dissemination-simulator/actions/runs/49816719934)

## What changed for a slow reader?

Conflation reduced serialized payload and measured interface traffic in
all 72 pairs. It increased the delayed reader's mean book age in 60.
All 12 exceptions had one queue slot and equal extra work per frame.

**Equal 5 ms delays.** Entries are median paired changes from reset to
conflation. Credit limits the number of outstanding messages per stream.

| Queue slots | Credit | Loopback age | Loopback traffic | Netem age | Netem traffic |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | −0.14 ms | −45.1% | −0.15 ms | −77.7% |
| 1 | 4 | −0.35 ms | −49.1% | −0.36 ms | −70.9% |
| 4 | 1 | +13.05 ms | −28.3% | +19.47 ms | −64.7% |
| 4 | 4 | +12.67 ms | −28.1% | +12.67 ms | −57.7% |

With one slot and one credit, median loopback age was 8.68 ms for reset
and 8.53 ms for conflation. On netem it was 10.90 and 10.75 ms. Neither
policy delivered a single individual transition to all four readers in
those 12 trials. The small age differences do not establish equivalence
or a reliable speed advantage. The [excluded first sweep](#earlier-run-excluded)
reported the opposite sign on loopback.

With four slots and four credits, omitting extra snapshot work increased
the loopback age penalty from 12.67 ms to 20.37 ms. Charging 1 μs per
level also yielded 20.37 ms after rounding. A reset replaces the entire
queue. Tail-only conflation can
leave three older frames ahead of the newest state. These trials did
not measure residence time in each queue position.

The rerun generated 4,320,016 events across 144 trials. Each trial had
29,999–30,001 events and one scheduling sample per event. The 12 netem
profiles recorded 18,394 packet drops in aggregate.

## What was measured

Four readers subscribed to a single synthetic book starting with 250 levels per
side. Three readers processed messages immediately. One incurred 5 ms of extra
work per incremental frame, including a merged frame. The same reader incurred
either 0 ms, 1 μs per received level, or 5 ms of extra work per snapshot.
All readers still performed actual validation and book updates. The extra
delays model a consumer's work. They are not measured parsing times.

The source scheduled 1,000 updates/s on average with a 5× burst for 20 ms
every 200 ms. CRC32C covered the top ten levels per side every 100 updates.
Each trial used one second of warmup and 30 seconds of observation. Queue
capacity and delivery credit were varied independently. Receipts were sent
per frame. There was no application-level loss injection.

Each of 12 workers ran one queue, credit and cost combination. The worker
ran plain TCP loopback first, then applied 1 ms delay, 200 μs jitter and
0.1% random loss on the namespace's loopback device in both directions.
Kernel drops are totals over the profile, including warmup. TCP can retransmit
lost packets. No trial used a physical network.

Within a profile, reset and conflation ran consecutively with the same
simulation seed. Reset went first for seeds 123 and 125 and second for 124.
The seed controls the book. Kernel loss and thread scheduling vary. Three pairs
per cell describe variation on one worker. Worker hardware varies across
cells. Order effects, shared-host noise and the fixed transport order limit
comparisons across cells.

## Reading the CSVs

- Age integrates time since the source timestamp of the last applied book
  state. A positive age change means the delayed reader saw an older book
  with conflation. The endpoints are the smallest and largest paired
  differences across seeds.
- Each percentage change compares rates within a pair. Divide each counter
  by its measured wall time, then compute 100 × (conflate / reset − 1).
  Payload counts serialized server messages. Loopback traffic includes both
  directions and framing. CPU time covers the whole process.
- Coverage is the share of generated transitions applied individually by
  all four readers during the interval. Its change is in percentage points.
  A snapshot or a merged frame can update state without preserving that
  history. Snapshot latency includes injected delay and pools all clients.
  Empty percentiles indicate no samples.
- Each central estimate is a separate median. Subtracting the two median ages
  can give a different answer from the median of the paired differences.
  The three-pair ranges are not confidence intervals.

## Reproduce

Use the [Linux runner instructions](../experiments.md#replicate-on-linux)
at [7122543](https://github.com/Pratzz1202/market-data-dissemination-simulator/commit/7122543a8b0cd4f6a18374e9116fb7c617a0733b)
for the executable and runner settings. From the repository root at the
revision containing the data, recompute the table with Python 3.

~~~sh
python3 tools/summarize_recovery.py docs/linux-recovery/trials.csv | diff -u docs/linux-recovery/summary.csv -
~~~

The script also accepts the 24 per-profile CSVs from a fresh workflow
as separate arguments. It checks the complete matrix, timing counts,
coverage, policy activity and offered rate before computing the medians.

## Earlier run excluded

In the [first sweep](https://github.com/Pratzz1202/market-data-dissemination-simulator/actions/runs/49813888244),
six trials had one fewer source scheduling sample than the sequence counter.
The old implementation read the counter and toggled collection in separate
operations. The replacement uses the same start-inclusive, end-exclusive
interval for generation, application and book age. We retained the original
[rows](initial/trials.csv) and [runner metadata](initial/runners.csv) for audit.
The table uses only the rerun.
