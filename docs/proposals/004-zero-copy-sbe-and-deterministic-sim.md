# Proposal 004: Bounded-Memory Telemetry and Deterministic Fault-Injection Simulation

## Summary and staged order

This proposal defines two independent engineering workstreams implemented in sequence:

1. **Stage 1 — Bounded-Memory Latency Histograms (`tools/loadtest.cpp`)**: Implement first. Replace duration-proportional sample vectors with fixed-size logarithmic-linear histograms while keeping snapshot and incremental latency distributions cleanly separated.
2. **Stage 2 — Single-Threaded Deterministic Simulation Testing (`DST`) Harness**: Implement second. Deterministically reproduce subscription races, lost updates, reconnect/backoff timing, watchdog timeout ordering, and recovery failures from one seed while preserving multi-threaded in-process gRPC and loopback TCP coverage alongside DST.

Codec changes (SBE), shared serialized payload caches, shared/hybrid book containers, and gRPC Callback migration remain out of scope until flamegraphs isolate actual bottlenecks.

---

## Stage 1: Constant-Memory Bounded Latency Telemetry (`HdrHistogram`)

### Problem statement (`tools/loadtest.cpp:507-536`)

`SessionStats` retains every sample in unbounded `std::vector<uint64_t>` buffers (`incremental_latencies_ns`, `snapshot_latencies_ns`) and calls `std::sort` post-run. Arbitrary pre-reservation bounds fail whenever rates or durations exceed capacity hints and leave snapshot latencies unbounded.

### Proposed design

- Implement a fixed-memory logarithmic-linear histogram helper (`common/hdr_histogram.h`, following Gil Tene's precision design: 3 significant digits / $\le 0.1\%$ relative bucket width over `[0, 60 s]`).
- **Separate distributions**: Maintain two independent histograms per `SessionStats` (`incremental_histogram` and `snapshot_histogram`) so sporadic $O(L)$ snapshot resets are never blended into steady-state incremental percentiles.
- **Boundary semantics (`0` and `> 60 s`)**:
  - **Zero (`value == 0`)**: Map `0 ns` deterministically to bucket `0` via linear lowest sub-bucket units with explicit zero/unsigned guards (no `std::bit_width(0)` underflow).
  - **Overflow (`value > kMaxTrackableNs = 60'000'000'000`)**: Clamp bucket increments to the top representable bucket while recording exact `uint64_t overflow_count` and exact un-clamped `uint64_t max_value_ns` (plus `min_value_ns`). Summary output prints `overflow_samples` and true `max` explicitly so stalls past `60 s` are never silent.
- Allocate histograms once per worker before warmup and merge counts post-run in $O(\text{buckets})$ with zero `std::sort`.
- *(Pairwise `--measure_fanout` trace correlation (`SessionStats::trace`) remains scoped separately from latency histograms.)*

---

## Stage 2: Single-Threaded Deterministic Simulation Testing (`DST`)

### Problem statement

`Simulator` is deterministic per call sequence (`tests/test_replay_determinism.cpp`), whereas `MarketDataServiceImpl` + `ClientSession` (`tests/test_integration.cpp`, `tests/test_stream_lifecycle.cpp`) execute across OS threads, `steady_clock::now()`, and in-process gRPC (`InProcessChannel`). Scheduling races across `Subscribe`/`Unsubscribe`, `ResyncRequest`, `StreamWatch`, disconnect-before-recovery budgets, and drops cannot be reproduced deterministically from one seed.

### Proposed design (grounded in FoundationDB / TigerBeetle DST)

1. **Timing & transport seams + independent book models**:
   - Inject virtual `IClock` and an in-memory bidirectional endpoint abstraction beneath `ClientConnection` / `ClientSession` state machines (`ApplyEngine`, delivery windows, generations, and reconnect state).
   - Keep `server::OrderBook` (`server/order_book.{h,cpp}`) and `client::OrderBookView` (`client/order_book_view.{h,cpp}`) independent implementations so client verification (`TestClientBookMatchesServerBook`) is never weakened by shared container code.
2. **Strict total event ordering (`SimWorld`)**:
   - Store scheduled events as `(uint64_t virtual_ns, uint64_t seq_id, EventFn)` ordered lexicographically by `(virtual_ns, seq_id)` (monotonically incrementing `seq_id`), guaranteeing deterministic FIFO tie-breaking when multiple events fire at the same `virtual_ns`.
3. **Seeded fault injection & concurrent suite preservation**:
   - Deterministically inject drops, delays, mid-resync disconnects, invalid/regressive snapshots, slow callbacks, watchdog timeouts, and clock jumps; log `(seed, virtual_ns, seq_id)` on assertion failures.
   - Keep existing multi-threaded **in-process gRPC** suites (`test_integration`, `test_stream_lifecycle`) under ASan+UBSan alongside `--loopback` TCP socket benchmarks (`mdd_loadtest --loopback`, `tools/recovery_study.py`) so locking, condition variables, and gRPC framing remain exercised.

---

## Verification criteria

1. **Stage 1 (`HdrHistogram` in `mdd_loadtest`)**:
   - Verify relative quantile error $\le 0.2\%$ against `std::sort` **for representable values within `[0, 60 s]`** (3 significant digits).
   - Independently assert exact `overflow_count` and exact un-clamped `max_value_ns` across injected values exceeding `60 s` (since clamping `61 s` to `60 s` introduces ~`1.64%` clamped error by design).
   - Confirm separate `incremental` and `snapshot` summaries and zero latency-buffer heap allocations during a 60-second `10,000 updates/s` run.
2. **Stage 2 (`DST` harness)**:
   - Execute 1,000+ seeded deterministic fault runs (`< 5s` in `ctest`) covering same-timestamp tie-breaking determinism, disconnect-before-recovery limits, watchdog timeout ordering, and silent-drop recovery alongside real-concurrency in-process gRPC suites.
