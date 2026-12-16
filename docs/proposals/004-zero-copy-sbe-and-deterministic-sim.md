# Proposal 004: Bounded-Memory Telemetry and Deterministic Fault-Injection Simulation

## Summary and phased order

This proposal replaces speculative architecture rewrites with two independent, sequentially prioritized engineering deliverables:

1. **Stage 1 — Bounded-Memory Latency Histograms (`tools/loadtest.cpp`)**: Implement first. Replace duration-proportional sample vectors with fixed-size logarithmic-linear histograms while keeping snapshot and incremental latency distributions cleanly separated.
2. **Stage 2 — Single-Threaded Deterministic Simulation Testing (`DST`) Harness**: Implement second. Deterministically reproduce subscription races, lost updates, reconnect/backoff timing, watchdog timeout ordering, and recovery failures from one seed, while preserving real OS-thread in-process gRPC suites alongside DST.

Shared serialized payload fan-out, SBE binary wire encoding, shared/hybrid book storage, and gRPC Callback migration remain **explicitly deferred** (documented below with technical rationale).

---

## Stage 1: Constant-Memory Bounded Latency Telemetry (`HdrHistogram`)

### Problem statement (`tools/loadtest.cpp:507-536`)

`SessionStats` appends every latency observation into unbounded `std::vector<uint64_t>` buffers (`incremental_latencies_ns`, `snapshot_latencies_ns`) and calls `std::sort` in `Summarize` post-run. Speculative `reserve()` estimates fail cleanly whenever rates or durations exceed hardcoded caps and leave `snapshot_latencies_ns` unbounded.

### Proposed design

- Implement a compact fixed-memory logarithmic-linear histogram helper (`common/hdr_histogram.h`, following Gil Tene's sub-bucket structure: 3 significant digits / $\le 0.1\%$ relative bucket width over `[1 ns, 60 s]`).
- **Maintain separate per-message-type distributions**: Each `SessionStats` holds **two independent histograms**—`incremental_histogram` and `snapshot_histogram`—so sparse full-book snapshot resets ($O(L)$ payloads) are never blended with steady-state incremental updates.
- **Explicit zero and overflow edge-case semantics**:
  - **Zero values (`value == 0`)**: Linear lowest sub-bucket unit resolution starts at `0 ns`, mapping `0` deterministically into bucket index `0` without unsigned bit-scan underflow (`std::bit_width(0)` guards).
  - **Values exceeding `60 s` (`value > kMaxTrackableNs = 60'000'000'000`)**: Clamp the bucket write to the top representable bucket **and** increment a dedicated `uint64_t overflow_count` while updating exact observed `uint64_t max_value_ns` (also record true `min_value_ns`). Reports print `overflow_samples=<count>` and exact `max=<ns>` whenever `overflow_count > 0` so extreme stalls are never dropped or silently truncated.
- Pre-allocate each `SessionStats` histogram once **before** warmup begins; post-stop aggregation merges bucket counts across worker threads in $O(\text{buckets})$ with zero `std::sort` and zero heap growth during measurement.
- *(Pairwise `--measure_fanout` trace correlation (`SessionStats::trace`) captures per-`(instrument, seq)` cross-client timestamps and remains scoped separately from per-client latency histograms.)*

---

## Stage 2: Single-Threaded Deterministic Simulation Testing (`DST`)

### Problem statement

While `Simulator` is deterministic per call sequence (`tests/test_replay_determinism.cpp`), protocol integration and lifecycle suites (`tests/test_integration.cpp`, `tests/test_stream_lifecycle.cpp`) execute across real OS threads, `steady_clock::now()`, and in-process gRPC (`InProcessChannel`). Scheduling interleavings between `Subscribe`/`Unsubscribe`, `ResyncRequest`, `StreamWatch` timers, invalid-snapshot reconnect budgets, and queue drops cannot be reproduced deterministically from one seed.

### Research foundation

- **FoundationDB & TigerBeetle Deterministic Simulation Testing (DST)**: Driving real protocol state machines on one thread over a virtual clock, seeded PRNG, and deterministically ordered discrete-event scheduler replays complex distributed fault schedules in milliseconds.

### Proposed design

1. **Minimal timing and transport seams**:
   - Inject `IClock` (virtual monotonic/wall nanoseconds) and an in-memory bidirectional endpoint abstraction beneath `ClientConnection` / `ClientSession` state machines (`ApplyEngine`, delivery windows, generations, and recovery state transitions).
   - Keep `server::OrderBook` (`server/order_book.{h,cpp}`) and `client::OrderBookView` (`client/order_book_view.{h,cpp}`) completely separate implementations so independent client verification (`TestClientBookMatchesServerBook`) is never weakened by shared container code.
2. **Strict total event ordering in `SimWorld`**:
   - Represent scheduled simulator events as `(uint64_t virtual_ns, uint64_t seq_id, EventFn)` inside the min-heap scheduler, where `seq_id` increases strictly (`next_seq_id_++`) on every enqueue.
   - Ordering lexicographically by `(virtual_ns, seq_id)` (FIFO on ties at identical `virtual_ns`) establishes a **strict total order**, preventing standard-library `priority_queue` heap instability or nondeterministic tie-breaking across platforms when two actors schedule events at the exact same timestamp.
3. **Seeded fault injection**:
   - Deterministically inject dropped/reordered/delayed frames, mid-resync disconnects, invalid/regressive snapshots, blocked user callbacks, watchdog expirations, and virtual clock steps. Failing runs print `(seed, virtual_ns, seq_id)` for exact one-seed replay.
4. **Coexistence with real concurrency and TCP tests**:
   - Retain existing multi-threaded **in-process gRPC** suites (`test_integration`, `test_stream_lifecycle`) under ASan+UBSan to continue verifying mutex locking, condition-variable wakeups, thread teardown, and gRPC state transitions, alongside `--loopback` TCP socket benchmarks (`mdd_loadtest --loopback`, `tools/recovery_study.py`). DST complements—never replaces—real OS-thread concurrency coverage.

---

## Explicitly deferred rewrites (and technical objections)

| Deferred rewrite | Why deferred from active scope |
| --- | --- |
| **Protobuf "16-byte fixed-offset patching" + `shared_ptr` fan-out** | **Protocol incompatibility**: `generation = 8` and `delivery_id = 9` in `ServerMsg` (`proto/mdd.proto:122-123`) are `uint64` Protobuf **LEB128 varints** (1–10 value bytes + tag), not fixed 8-byte fields. They cannot be patched at fixed `[0..15]` offsets inside standard Protobuf framing without breaking wire compatibility. Moreover, encoding once still leaves $O(N)$ queue/socket fan-out, and shared atomic `shared_ptr` control blocks add refcount contention without profiler proof that serialization is the bottleneck. |
| **SBE binary wire codec** | Defer until flamegraphs separate Protobuf encode CPU from HTTP/2 framing, mutex contention, and scheduling delays. |
| **Shared hybrid flat + tail `OrderBook` storage** | (1) Unifying `OrderBook` and `OrderBookView` compromises independent server-vs-client state verification; (2) configured `levels_per_side` does not bound active future levels when `mid_price` drifts away from stale opposite levels. |
| **gRPC Callback API (`ServerBidiReactor`) & speculative `%` targets** | Moving from sync reader/writer threads to callbacks does not guarantee core-count execution or lower tail latency (gRPC EventEngine executors, locks, and flow control still govern concurrency); any transport refactor must follow isolated A/B profiling rather than unmeasured `%` targets. |

---

## Independent evaluation plans

1. **Stage 1 (`HdrHistogram` in `mdd_loadtest`)**:
   - Unit-test boundary inputs (`0`, `1`, mid-range values, `kMaxTrackableNs`, and `kMaxTrackableNs + 1'000'000'000`), verifying exact `overflow_samples` and `max_value_ns` reporting and $\le 0.2\%$ relative quantile error against exact `std::sort`.
   - Verify separate `incremental` and `snapshot` summaries and zero latency-buffer heap growth during a 60-second `10,000 updates/s` benchmark.
2. **Stage 2 (`DST` harness)**:
   - Execute 1,000+ seeded single-threaded fault runs (`< 5s` in `ctest`) covering same-timestamp tie-breaking determinism, disconnect-before-recovery budgets, watchdog timeout ordering, and silent-drop recovery alongside existing multi-threaded in-process gRPC tests under ASan+UBSan.
