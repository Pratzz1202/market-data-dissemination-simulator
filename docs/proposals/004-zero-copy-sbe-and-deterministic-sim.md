# Proposal 004: Deterministic Fault-Injection Simulation and Bounded-Memory Telemetry

## Summary and scope narrowing

Prior drafts of this proposal bundled six unrelated architectural rewrites—shared serialized payloads with fixed-offset Protobuf patching, SBE wire encoding, unified hybrid order book storage, gRPC Callback reactors, deterministic simulation testing (DST), and bounded-memory histograms.

This revision **splits out and scopes PR #7 exclusively to two independent, high-leverage engineering projects**:

1. **Workstream A — Single-Threaded Deterministic Simulation Testing (`DST`) Harness**: Deterministically reproduce subscription races, lost updates, reconnect/backoff timing, watchdog timeout ordering, and recovery failures from a single seed.
2. **Workstream B — Bounded-Memory Latency Histograms (`tools/loadtest.cpp`)**: Eliminate duration-proportional vector growth and hot-path allocation jitter during long or high-rate runs (`10k+ updates/s`).

Shared payload serialization, SBE encoding, alternative/shared book storage, and gRPC Callback migration are **explicitly deferred** (documented below with technical rationale, including wire-format incompatibility of fixed-offset Protobuf varint patching).

---

## Workstream A: Single-Threaded Deterministic Simulation Testing (`DST`)

### Problem statement

While `Simulator` is deterministic per call sequence (`tests/test_replay_determinism.cpp`), end-to-end protocol tests (`tests/test_stream_lifecycle.cpp`, `tests/test_integration.cpp`) execute across real OS threads, `steady_clock::now()`, sockets, and gRPC scheduling. Races between `Subscribe`/`Unsubscribe`, `ResyncRequest`, `StreamWatch` ping timeouts, invalid-snapshot reconnect caps, and out-of-order queue drains require sleeps and can still flake under CI load rather than replaying deterministically from a seed.

### Research foundation

- **FoundationDB & TigerBeetle Deterministic Simulation Testing (DST)**: Driving protocol state machines against a simulated event scheduler (`(virtual_ns, tie_break, actor)` min-heap), a single virtual clock, and one seeded PRNG allows deterministic reproduction of multi-actor network faults, clock jumps, and asymmetric slowdowns orders of magnitude faster than wall-clock integration tests.

### Proposed design

1. **Minimal timing and transport seams**:
   - Inject `IClock` (virtual steady/wall nanoseconds advancing strictly on simulated event delivery) into stream timing decisions and extract an in-memory bidirectional message pipe interface beneath `ClientConnection` / `ClientSession` state machines (`ApplyEngine`, delivery windows, generations, and reconnect state transitions).
   - Keep `server::OrderBook` (`server/order_book.{h,cpp}`) and `client::OrderBookView` (`client/order_book_view.{h,cpp}`) strictly separate so independent client verification (`TestClientBookMatchesServerBook`) is never weakened by shared container code.
2. **Seeded single-threaded fault injector (`SimWorld`)**:
   - Events advance cleanly in virtual time with deterministic fault injection:
     - dropped or delayed incremental/watermark frames,
     - mid-stream disconnect before/during `ResyncRequest` and backoff cooldown,
     - invalid, regressive, or truncated `Snapshot` payloads triggering bounded retry escalation,
     - stalled server flush vs stalled client callback triggers for watchdog timeout ordering.
   - Any failing invariant logs `(seed, step, event)` and replays identically in milliseconds on one thread.
3. **Coexistence with live gRPC tests**: Real TCP/in-process gRPC suites (`test_integration`, `test_stream_lifecycle`) remain intact under ASan+UBSan to test kernel sockets, real threads, and gRPC serialization boundaries.

---

## Workstream B: Constant-Memory Bounded Latency Telemetry (`HdrHistogram`)

### Problem statement (`tools/loadtest.cpp:507-536`)

`SessionStats` appends every sample into unbounded `std::vector<uint64_t>` buffers (`incremental_latencies_ns`, `snapshot_latencies_ns`) and calls `std::sort` in `Summarize` post-run. Speculative `reserve()` estimates cannot bound memory across long runs or varied event rates, still leave `snapshot_latencies_ns` unbounded, and risk capacity overflows when actual event volume exceeds arbitrary hardcoded hints.

### Proposed design

- Extract a standalone fixed-memory logarithmic-linear histogram helper (`common/hdr_histogram.h`, following Gil Tene's precision/sub-bucket design: 3 significant digits / ~0.1% relative bucket resolution across `[1 ns, 60 s]`).
- Allocate one histogram struct per `SessionStats` **before** warmup begins (no hot-path heap allocations during warmup or measurement regardless of duration or update rate).
- Merge per-client histograms in $O(\text{buckets})$ post-stop to compute `p50`, `p99`, `p999`, `max`, and sample counts cleanly without `std::sort`.
- *(Note: Pairwise `--measure_fanout` trace correlation (`SessionStats::trace`) captures per-`(instrument, seq)` cross-client timestamps and should be bounded/streamed separately rather than conflated with percentile histograms.)*

---

## Explicitly deferred rewrites (and technical objections)

| Deferred rewrite | Why deferred from active scope |
| --- | --- |
| **Protobuf "16-byte fixed-offset patching" + `shared_ptr` fan-out** | **Protocol incompatibility**: `generation = 8` and `delivery_id = 9` in `ServerMsg` (`proto/mdd.proto:122-123`) are `uint64` Protobuf **LEB128 varints** (1–10 value bytes + tag), not fixed 8-byte fields. They cannot be patched at fixed `[0..15]` offsets inside standard Protobuf wire framing without breaking compatibility or replacing the outer envelope. Moreover, encoding once still leaves $O(N)$ queue/socket fan-out, and shared atomic `shared_ptr` control blocks introduce cache-line contention unless profiling proves Protobuf encoding is the bottleneck. |
| **SBE binary wire codec** | Defer until flamegraphs isolate wire serialization overhead from gRPC HTTP/2 framing and scheduling delays. |
| **Shared hybrid flat + tail `OrderBook` storage** | (1) Unifying `OrderBook` and `OrderBookView` compromises independent server-vs-client state verification; (2) configured `levels_per_side` does not bound future active price levels as `mid_price` drifts away from stale opposite-side levels, so initial depth does not prevent runtime allocations cleanly. |
| **gRPC Callback API (`ServerBidiReactor`) & unmeasured `30%` target** | Switching sync reader/writer threads to async callbacks does not automatically bound thread execution to core count or lower tail latency (gRPC EventEngine executors, serialization locks, and flow control dominate). Any transport refactor requires isolated A/B profiling rather than a multi-system bundle or speculative `%` claims. |

---

## Independent evaluation plans

1. **Workstream A (DST harness)**:
   - Execute 1,000+ seeded deterministic fault runs inside `ctest` (< 5s runtime) covering subscription/unsubscription races, lost incrementals, watchdog timeout ordering, and invalid-snapshot reconnect bounds.
   - Falsification: Every injected fault must deterministically reproduce on retry with exact sequence/book parity or explicit terminal error code, and detect intentionally introduced protocol bugs reliably.
2. **Workstream B (`HdrHistogram` in `mdd_loadtest`)**:
   - Verify bounded bucket accuracy against exact `std::sort` percentiles across synthetic and live runs (max relative error $\le 0.2\%$ at 3 significant digits).
   - Run 60-second `10,000 updates/s` benchmark and verify zero hot-path latency vector reallocations and flat RSS growth from latency sample tracking after warmup.
