# Proposal 003: Runtime Book Checksums, Per-Instrument Liveness, and Fan-Out Fairness

## Summary and priority split

This proposal separates work into two tracks evaluated independently:

- **Track 1 (Highest engineering priority)**: Runtime book state verification (`Incremental`, `Snapshot`, and `Watermark` CRC32C checksums) and disambiguated per-instrument liveness monitoring.
- **Track 2 (Separate follow-up study)**: Rotating fan-out dispatch (`Publisher::PublishIncremental`), transport bufferbloat controls (`TCP_NOTSENT_LOWAT`, gRPC HTTP/2 BDP/lookahead tuning), and BBO state-disagreement / AoII-family metrics.

## Problem statement

Four protocol and transport blind spots remain open on the live streaming path:

1. **Sequence continuity alone does not prove book correctness**: `ApplyEngine::OnIncremental` validates `prev_seq == last_seq` (`client/apply_engine.cpp:76`). As shown by the historical depth-truncation bug (`tests/test_integration.cpp:362-386`), valid contiguous sequence numbers cannot detect missing levels, partial mutations, or local corruption in live clients. Existing `Watermark` frames are also unreliable checksum carriers by themselves because `ClientConnection::Enqueue` skips incoming watermarks whenever the per-instrument queue is non-empty (`server/publisher.cpp:31`) and overwrites any trailing queued watermark when the next incremental arrives (`server/publisher.cpp:33-35`).
2. **Stream-wide liveness conflates distinct failure modes**: `StreamWatch` (`client/client_session.cpp:14-63`) updates `last_read_` on *any* incoming message (`client/client_session.cpp:277`) and runs callbacks synchronously on the read thread via `HandleServerMessage(incoming)` (`client/client_session.cpp:287`). Consequently, active traffic on `BTC-USD` masks a stalled publisher on `AAPL`, a slow user callback starves `Read()` until `StreamWatch` cancels the healthy connection, and a congested subscriber (`ClientConnection` backpressure) cannot be distinguished from an upstream stall.
3. **Deterministic fan-out ordering bias (`server/publisher.cpp:239-262`)**: `SubscriptionManager::SubscribersFor` copies `std::unordered_set<std::string>` into a vector, and `Publisher::PublishIncremental` enqueues in that fixed order every tick, structurally favoring early elements in `targets` over later ones (though OS thread scheduling, serialization, flow control, and downstream callbacks also affect delivery skew).
4. **Incompletely measured transport bufferbloat and state-disagreement impact (`docs/resources.md`)**: Over TCP loopback with `max_inflight=0`, gRPC writes buffered in HTTP/2 and kernel sockets until client 0 fell `2,004.70 ms` behind without application queue overflows, and `tools/fanout.h` measures sequence-based delivery windows rather than top-of-book disagreement against server state.

## Research foundation

- **Kraken / OKX L2 book checksums**: Production feeds embed periodic CRC32 checksums over ordered top-$K$ price-size levels so live handlers detect divergence and recover via snapshot without waiting for offline logs.
- **Aquilina, Budish, & O'Neill ([SSRN 3636323](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=3636323), *QJE* 2022)**, **CloudEx (HotOS '21)**, **DBO (SIGCOMM '23, [arXiv:2303.16139](https://arxiv.org/abs/2303.16139))**, & **Jasper / Onyx (SIGCOMM '25, [arXiv:2402.09527](https://arxiv.org/abs/2402.09527))**: Equalizing multi-subscriber delivery windows requires addressing ordering bias alongside transport queueing and scheduling variance.
- **Maatouk, Kriouile, Assaad, & Ephremides ([arXiv:1907.06604](https://arxiv.org/abs/1907.06604), *The Age of Incorrect Information*)**: Full AoII weights incorrect state by continuous penalty functions over mismatch episode duration $\int g(t) s(X_t, \hat{X}_t)\,dt$; binary quote disagreement fraction ($g(t)=1$) captures mismatch prevalence cleanly, while tracking episode durations alongside it avoids mislabeling the metric as complete AoII.
- **Cloudflare Engineering (*Optimizing HTTP/2 prioritization with BBR and tcp_notsent_lowat*, 2018)** & gRPC HTTP/2 socket arguments: Limiting unsent kernel socket buffers (`TCP_NOTSENT_LOWAT`) and disabling automatic BDP lookahead inflation bounds in-kernel queueing under backpressure.

---

## Track 1: Guaranteed Checksum Delivery & Per-Instrument Liveness

### 1. Guaranteed CRC32C checksum delivery across `Incremental`, `Snapshot`, and `Watermark`

`common/recording.cpp:19-32` already implements a Castagnoli CRC32C (`Extend`).

- Extract `common/crc32c.h` so `Simulator`, `ApplyEngine`, and `RecordReader` share one hash implementation.
- Add shared optional checksum fields to **`Watermark`**, **`Incremental`**, and **`Snapshot`** in `proto/mdd.proto`:
  - `uint32 book_crc32c = ...;`
  - `uint32 checksum_depth = ...;` (`0` = omitted; `UINT32_MAX` = full book)
- **Deterministic canonical input layout**: Serialize little-endian `(int64 price, int64 size)` for top `checksum_depth` bids (descending) followed by sentinel `(0, 0)` and top `checksum_depth` asks (ascending) directly in memory without string formatting.
- **Why carrying checksums on `Incremental` and `Snapshot` as well as `Watermark` is mandatory**:
  - In `ClientConnection::Enqueue` (`server/publisher.cpp:31-36`), watermarks are dropped when `!queue.empty()` and overwritten by subsequent incrementals. Under steady or congested publishing, a slow or saturated client may **never receive a `Watermark`**.
  - Attaching `book_crc32c` inside `Simulator::GenerateIncremental` once every $K$ updates (e.g., `seq % checksum_every_n == 0`, computed under `state->mu` right after applying the batch) and inside `BuildSnapshot` ensures every stream delivers checksums via:
    1. delivered `Incremental` frames at most once every $K$ updates during active traffic,
    2. `Watermark` frames every 250 ms during quiet/idle intervals (`queue.empty()`), and
    3. `Snapshot` frames on initial subscribe, queue overflow reset (`EnqueueReset`), or client resync.
  - Consequently, detection latency is bounded by **at most $K$ applied updates** under continuous traffic (or **250 ms** during idle watermarks), rather than making an ungrounded 250 ms claim under persistent queue congestion.
- **Client verification rule (`ApplyEngine`)**:
  - After applying an `Incremental`, `Snapshot`, or receiving a `Watermark` where `watermark.seq() == state.last_seq` and `checksum_depth > 0`, compute local CRC32C over top `checksum_depth` levels.
  - On mismatch, emit `ResyncRequest(reason="CHECKSUM_MISMATCH", last_seq_seen=state.last_seq)` subject to bounded consecutive resync limits (`max_resync_retries`, preventing infinite mismatch storms if server generation diverges).

### 2. Disambiguating the 4 per-instrument liveness states

Stream-level read heartbeats (`StreamWatch`) alone cannot distinguish among healthy idle instruments, hung generators, congested subscribers, and blocked user callbacks. The monitoring design explicitly separates them:

| Condition | Publisher loop state | Client read thread / queue | Client callback state | Observable distinction & action |
| --- | --- | --- | --- | --- |
| **Quiet healthy instrument** (`AAPL` idle while `BTC-USD` streams) | Loop alive; emits 250 ms `Watermark(seq=last_seq)` | Queue empty -> `Watermark` delivered on wire every ~250 ms | Idle | Per-instrument `last_rx_steady_ns` stays `< instrument_stall_timeout_ms`; healthy. |
| **Stalled publisher** (`RunInstrumentLoop` hung on deadlock or CPU starvation) | `last_loop_tick_steady_ns[id]` stops advancing | Queue empty; other symbols or `Pong` keep stream `Read()` alive | Idle | Server exports `mdd_instrument_loop_stall_seconds`; client sees `last_rx_steady_ns` expire while `Pong` is timely and not in callback -> reports `INSTRUMENT_STALL(id)`. |
| **Congested subscriber** (slow reader or HTTP/2 `window_` exhausted) | Loop alive; server `queues_[id]` non-empty or `window_` full (`dropped_watermarks > 0`) | Client reading slowly behind backlog (`consumed_through` lagging `next_delivery_id`) | Either slow per message or draining | Server exposes per-client queue occupancy / blocked `window_` duration; client knows `last_rx_steady_ns` stops only across full-window backpressure rather than an empty-queue publisher stall. Wait-free progress timestamps confirm publisher is alive. |
| **Client blocked inside user callback** (`on_incremental` / `on_snapshot`) | Loop alive; frames queue up in HTTP/2 / `ClientConnection` | Read thread stuck inside `HandleServerMessage(incoming)` (`client/client_session.cpp:287`), blocking `stream->Read(&incoming)` and starves `Pong` too! | `in_callback_since_ns != 0` exceeds callback threshold | `ClientSession` sets `in_callback_since_steady_ns` around user callback invocation. Watchdog reads that atomic before triggering `INSTRUMENT_STALL` or `STREAM_TIMEOUT`: if stuck in callback, logs/triggers `CLIENT_CALLBACK_BLOCKED` rather than misattributing fault to the server! |

---

## Track 2: Fan-Out Fairness, Transport Bufferbloat, and BBO Disagreement (Independent Study)

### 1. Rotating `fanout_cursor` in `Publisher::PublishIncremental`

- Rotate iteration start index in `Publisher::PublishIncremental` (`server/publisher.cpp:262`):
  `const size_t offset = fanout_cursor_.fetch_add(1, std::memory_order_relaxed) % targets.size();`
  iterating `targets[(i + offset) % targets.size()]`.
- **Scope claim kept honest**: Enqueue rotation eliminates static `unordered_set` iteration bias in `Publisher`, which removes *one* source of structural skew. Because OS scheduler preemption across writer threads, per-client protobuf encoding, flow-control stalls (`window_`), kernel sockets, and client processing still cause residual skew, no arbitrary threshold (such as $\pm 10\%$) is pre-assumed; instead we measure full empirical rank distributions (`p50`, `p95`, `p99`, and inter-rank IQR/max-min spread) across runs.

### 2. Transport bufferbloat ablation

- Add `--http2_bdp_probe <0|1>`, `--http2_lookahead_bytes <n>`, and Linux `TCP_NOTSENT_LOWAT` flags in `mdd_loadtest` / `mdd_server` to test kernel and HTTP/2 bufferbloat independently from application `max_inflight`.

### 3. BBO State Disagreement Metrics (Accurately Named)

Extend `tools/fanout.h` to record against the authoritative event trace / source book:
- **`bbo_disagreement_fraction`**: Fraction of `covered_ns` during which the subscriber's `(best_bid_price, best_bid_size, best_ask_price, best_ask_size)` differs from the source book at the corresponding timestamp.
- **`mean_bbo_mismatch_episode_ns` & `max_bbo_mismatch_episode_ns`**: Continuous duration distribution of incorrect-BBO episodes, plus optional time-integrated penalty (linear Age of Incorrect Information $\int (t - V_t) \mathbf{1}[\text{BBO}_t \ne \widehat{\text{BBO}}_t]\,dt$, following Maatouk et al. `arXiv:1907.06604`) clearly distinguished from the scalar disagreement fraction.

---

## Evaluation plan

1. **Track 1 — Corruption detection under idle AND saturated congestion**:
   - Inject silent single-level divergence after snapshot with zero sequence breaks under: (a) idle stream (detected on `Watermark`), and (b) continuous 5,000 updates/s congestion with queued deltas where watermarks are skipped (detected within $\le K$ applied updates on checksum-bearing `Incremental`, triggering `CHECKSUM_MISMATCH` and clean recovery).
2. **Track 1 — 4-state liveness attribution**:
   - Independently fault-inject: (a) quiet healthy symbol (`AAPL` 0 updates/s while `BTC-USD` runs 1,000/s) -> zero false `INSTRUMENT_STALL`; (b) paused generator loop -> `INSTRUMENT_STALL` within `instrument_stall_timeout_ms`; (c) slow reader saturating queue/`window_` -> identified as subscriber backpressure without blaming publisher; (d) slow `on_incremental` callback sleeping 2s -> attributed to `CLIENT_CALLBACK_BLOCKED`, not server `INSTRUMENT_STALL`.
   - Measure CRC32C overhead directly (`cpu_ms`, throughput) across $K \in \{100, 250, 1000\}$ at 100 subscribers and report observed cost rather than pre-committing an unmeasured percentage.
3. **Track 2 — Fairness and transport ablation**:
   - Measure 100-client rank medians and tails (`delivery_window_ns`) with fixed vs rotating `fanout_cursor`.
   - Compare `max_inflight=0` loopback `book_age_ns`, `bbo_disagreement_fraction`, and mismatch episode duration across `TCP_NOTSENT_LOWAT` $\in \{4096, 16384, \text{off}\}$ and `GRPC_ARG_HTTP2_BDP_PROBE` $\in \{0, 1\}$.
