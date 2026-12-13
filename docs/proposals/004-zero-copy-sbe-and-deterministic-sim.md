# Proposal 004: Zero-Copy Hot Path and Deterministic Protocol Simulation Testing

## Problem statement

Five structural design choices cap throughput, increase tail latency jitter, and prevent deterministic reproduction of distributed protocol races:

1. **Per-client Protobuf copy and re-serialization (`server/publisher.cpp:127-138, 259-282`)**: `Publisher::PublishIncremental` constructs one `mdd::ServerMsg` and copies it into $N$ per-client `std::deque<mdd::ServerMsg>` queues; each client's `WriteLoop` then independently serializes the Protobuf message. At 100 subscribers and 1,000 updates/s, identical market data is copied and Protobuf-encoded 100,000 times per second instead of once.
2. **Heap-allocated RB-tree order books (`server/order_book.h:54-55`, `client/order_book_view.h:30-31`)**: Both `OrderBook` and `OrderBookView` store levels in `std::map<int64_t, int64_t, ...>`, incurring dynamic node allocation on new price levels and pointer chasing on `TopBids`/`TopAsks` scans.
3. **Thread-per-stream synchronous gRPC (`server/market_data_service.cpp:69-148`)**: Every connected client consumes one gRPC server reader thread plus one dedicated `writer_thread`, creating ~200 runnable OS threads at 100 clients and introducing OS scheduler quantum noise in tail latencies.
4. **Wall-clock / OS-thread coupling in protocol tests**: While `Simulator` is deterministic per call sequence (`tests/test_replay_determinism.cpp`), `MarketDataServiceImpl` + `ClientSession` rely on real threads, `steady_clock::now()`, and `sleep_until`. Timeout races, reconnect interleavings, and flow-control edge cases cannot be reproduced from a single seed.
5. **Unbounded latency sample vectors (`tools/loadtest.cpp:513, 534-535`)**: `SessionStats` retains every nanosecond sample in `std::vector<uint64_t>` and runs `std::sort` post-test, growing memory linearly with duration $\times$ rate.

## Research and engineering foundation

- **LMAX Single Writer Principle, Aeron, & FIX Simple Binary Encoding (SBE)**: Isolate mutable state to a single writer thread without mutexes, share serialized immutable frames across consumers, and use fixed-offset flyweight binary codecs (`SBE`) on hot messages (`Snapshot`, `Incremental`) while retaining Protobuf for control/config/recording.
- **Erik Rigtorp (`SPSCQueue`)**: Cache-line isolation (`alignas(64)` / `128` for spatial prefetching) between producer write index and consumer read index, plus locally cached peer indices (`localReadIdxCache_` / `localWriteIdxCache_`), eliminates false sharing and MESI cache-line ping-ponging across threads.
- **Contiguous / Hybrid Order Books**: Sorted contiguous vectors (`std::vector<Level>`) or dense tick-indexed rings around the active spread eliminate pointer chasing and heap fragmentation for typical top-of-book access while falling back cleanly for sparse tail levels.
- **FoundationDB & TigerBeetle Deterministic Simulation Testing (DST)**: Replace wall-clock time and real sockets beneath the protocol state machines with a single-threaded event loop driven by a priority queue `(virtual_ns, event)`, a virtual clock, and a seeded PRNG that deterministically injects packet drops, stalls, disconnects, and clock jumps.
- **Gil Tene (`HdrHistogram`)**: Constant-memory logarithmic/linear bucketed histograms capture accurate `p50`/`p99`/`p999`/`max` latency without runtime allocations or post-run sorting.

## Proposed design

### 1. Serialize-once fan-out + optional SBE wire codec (`Publisher`)

- **Phase A (zero wire break, gRPC `ByteBuffer`)**:
  - Notice `mdd::ServerMsg` carries only two per-client fields: `generation` (field 8) and `delivery_id` (field 9), wrapping an identical `Snapshot` or `Incremental` payload.
  - Serialize the shared `Incremental` or `Snapshot` body **once** per publish cycle (or encode a fixed-header SBE frame where `generation` and `delivery_id` occupy fixed byte offsets `[0..15]`), and enqueue a `std::shared_ptr<const SerializedPayload>` + `(uint64_t generation, uint64_t delivery_id)` into each `ClientConnection` ring buffer.
  - Per-client overhead drops from $O(N \cdot \text{encode})$ + deep Protobuf copies to $O(1)$ reference-counted pointer enqueue and a 16-byte header patch.
- **Phase B (SBE binary hot-path codec)**:
  - Keep Protobuf for `ClientHello`/`ServerHello`, `InstrumentsConfig`, and `MDD2` archival recordings; define fixed-width little-endian SBE frames for `Incremental`, `Snapshot`, and `Watermark` inside `mdd_proto` / `common`, selectable via `ClientHello.capabilities` (`"sbe_v1"`).

### 2. Hybrid contiguous order book (`common/flat_order_book.h`)

- Consolidate the duplicated book logic in `server/order_book.{h,cpp}` and `client/order_book_view.{h,cpp}` into a shared template/class:
  - Maintain the top $D$ active levels per side (e.g., $D = 64$) in a sorted contiguous `std::vector<Level>` (fast `TopBids`/`TopAsks` memcpy/slice, hardware-prefetched binary search) backed by a sparse `std::map` only for deep tail levels beyond $D$ (or dense array when spread/depth stay bounded).
  - Pre-reserve storage at construction based on `levels_per_side` so steady-state updates allocate zero heap memory.

### 3. Single-threaded Deterministic Simulation Testing (DST) harness

- Extract minimal interfaces `IClock` (`uint64_t NowNs()`) and `IStreamTransport` beneath `ClientConnection` / `ClientSession` (or drive `ApplyEngine` + `ClientConnection` + `Simulator` directly through a `SimWorld` event loop):
  - `SimWorld` holds a min-heap of scheduled events `(virtual_ns, actor, callback)` and a single `std::mt19937_64` seed.
  - Fault injector deterministically triggers: message drops, delayed writes, asymmetric client stalls, mid-stream disconnects, clock backward/forward steps, regressive snapshots, and generation reuse.
  - Any failing seed replays the exact interleaving in milliseconds on one thread, without OS scheduler flakiness or `WaitUntil` sleeps.

### 4. Constant-memory `HdrHistogram` and gRPC Callback migration

- Replace per-client growing `std::vector<uint64_t>` in `tools/loadtest.cpp` with fixed-size power-of-2 log-linear buckets (mergeable across client threads post-stop in $O(\text{buckets})$).
- Migrate `MarketDataServiceImpl::Stream` from sync 2-thread-per-client (`grpc::ServerReaderWriter`) to gRPC's `ServerBidiReactor` (Callback API), bounding reactor threads to core count rather than `2 * clients`.

## Failure modes and edge cases

| Edge case | Mitigation |
| --- | --- |
| Shared `std::shared_ptr<const Payload>` mutated per client | Payload body is immutable `const`; per-client `generation`/`delivery_id` travel in a separate 16-byte prefix or reactor stack buffer. |
| Hybrid flat top-64 + tail map boundary promotion/demotion | Test explicitly across 10,000 updates removing top levels until tail promotes into top-64 and comparing byte-equality against `std::map` reference. |
| DST passes in simulation while real gRPC thread safety regresses | Keep existing real-gRPC `test_integration` and `test_stream_lifecycle` suites under ASan+UBSan alongside the fast DST fuzz suite. |
| `HdrHistogram` bucket rounding error | Use 3 significant digits (~0.1% relative bucket precision), strictly bounding quantization error vs exact percentiles. |

## Evaluation plan

1. **Microbenchmark (`OrderBook` & serialize-once)**: Measure `Apply` + `TopBids(10)` latency (ns/op) and heap allocations (`malloc` count) for `std::map` vs hybrid flat book across $L \in \{40, 500, 2000\}$.
2. **Fan-out benchmark (`1 x 100 @ 1k/s`)**: Compare sync 200-thread Protobuf-copy vs Callback reactor + serialize-once on `cpu_ms`, `p99`, `p999`, and `delivery_window_ns`.
3. **DST soak test**: Run 1,000 random seeds in `< 5s` inside `ctest` verifying zero silent book divergence, bounded memory, and clean recovery across injected faults.
   - **Falsification criteria**: Serialize-once + Callback API must reduce `1 x 100` fan-out `cpu_ms` and `p999` scheduler tail by $>30\%$ without violating `TestClientBookMatchesServerBook` or `mdd_replay --strict`.
