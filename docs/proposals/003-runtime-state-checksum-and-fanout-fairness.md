# Proposal 003: Runtime Book Checksums, Per-Instrument Liveness, and Fan-Out Fairness

## Structural split (two independent implementation PRs)

This proposal defines **two separate follow-up implementation tracks**, to be implemented and evaluated independently rather than bundled into one change:

- **Part I (Priority engineering workstream — Integrity & Liveness)**: Runtime CRC32C book state verification (`Incremental`, `Snapshot`, `Watermark`) and server-backed per-instrument liveness disambiguation (with an explicit zero-rate/idle-source prerequisite).
- **Part II (Separate measurement workstream — Fairness & Transport)**: Per-instrument fan-out cursor rotation (`Publisher::PublishIncremental`), transport bufferbloat controls (`TCP_NOTSENT_LOWAT`, gRPC HTTP/2 BDP/lookahead tuning), and BBO state-disagreement / mismatch-episode metrics.

## Problem statement

Four protocol and transport blind spots remain open on the live streaming path:

1. **Sequence continuity alone does not prove book correctness**: `ApplyEngine::OnIncremental` validates `prev_seq == last_seq` (`client/apply_engine.cpp:76`). As shown by the historical depth-truncation bug (`tests/test_integration.cpp:362-386`), valid contiguous sequence numbers cannot detect missing levels, partial mutations, or local corruption in live clients. Moreover, `ClientConnection::Enqueue` drops incoming watermarks whenever the per-instrument queue is non-empty (`server/publisher.cpp:31`) and overwrites any trailing queued watermark when the next incremental arrives (`server/publisher.cpp:33-35`).
2. **Stream-wide liveness conflates failure modes and lacks server attribution**: `StreamWatch` (`client/client_session.cpp:14-63`) updates `last_read_` on *any* incoming message (`client/client_session.cpp:277`) and invokes user callbacks synchronously on the read thread (`client/client_session.cpp:287`). Active traffic on `BTC-USD` masks a stalled publisher on `AAPL`, a slow user callback starves `Read()` until `StreamWatch` cancels the healthy connection, and from client-side silence alone a client **cannot** reliably distinguish an upstream publisher stall from downstream transport/queue congestion.
3. **Configuration lacks an explicit zero-rate idle mode**: `BuildRuntimeConfig` (`server/instrument_config.cpp:22-23`) treats `updates_per_sec == 0` as `default_updates_per_sec` (`100/s`), leaving no supported configuration for a genuinely quiet instrument (`0 updates/s` with heartbeats only).
4. **Deterministic fan-out ordering bias (`server/publisher.cpp:239-262`)**: `SubscriptionManager::SubscribersFor` copies `std::unordered_set<std::string>` into a vector, and `Publisher::PublishIncremental` enqueues in that fixed iteration order every tick. While rotation addresses this single bias, OS thread scheduling, serialization cost, HTTP/2 flow control, socket buffering, and downstream client execution still drive delivery skew (`delivery_window_ns`), and `max_inflight=0` kernel/HTTP/2 bufferbloat remains unmeasured against `TCP_NOTSENT_LOWAT`.

## Research foundation

- **Kraken / OKX L2 book checksums**: Production feeds embed periodic CRC32 checksums over ordered top-$K$ price-size levels so live handlers detect state divergence and recover via snapshot without waiting for offline replay.
- **Aquilina, Budish, & O'Neill ([SSRN 3636323](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=3636323), *QJE* 2022)**, **CloudEx (HotOS '21)**, **DBO (SIGCOMM '23, [arXiv:2303.16139](https://arxiv.org/abs/2303.16139))**, & **Jasper / Onyx (SIGCOMM '25, [arXiv:2402.09527](https://arxiv.org/abs/2402.09527))**: Equalizing multi-subscriber delivery windows requires mitigating structural ordering bias alongside transport queueing and scheduling skew.
- **Maatouk, Kriouile, Assaad, & Ephremides ([arXiv:1907.06604](https://arxiv.org/abs/1907.06604), *The Age of Incorrect Information*)**: Full AoII weights incorrect state by continuous penalty functions over mismatch duration $\int g(t) s(X_t, \hat{X}_t)\,dt$; binary quote disagreement fraction ($g(t)=1$) captures mismatch prevalence cleanly and should be paired with continuous mismatch episode durations (`mean` / `max` mismatch duration) rather than mislabeling the fraction alone as full AoII.
- **Cloudflare Engineering (*Optimizing HTTP/2 prioritization with BBR and tcp_notsent_lowat*, 2018)** & gRPC HTTP/2 socket arguments: Limiting unsent kernel socket buffers (`TCP_NOTSENT_LOWAT`) and disabling automatic BDP lookahead inflation bounds in-kernel queueing under backpressure.

---

## Part I: Runtime State Verification & Server-Backed Liveness (Separate PR A)

### 1. CRC32C checksum coverage and delivery guarantees (`Incremental`, `Snapshot`, `Watermark`)

`common/recording.cpp:19-32` already implements a Castagnoli CRC32C (`Extend`).

- Extract `common/crc32c.h` so `Simulator`, `ApplyEngine`, and `RecordReader` share one checksum implementation.
- Add optional checksum fields to **`Watermark`**, **`Incremental`**, and **`Snapshot`** in `proto/mdd.proto`:
  - `uint32 book_crc32c = ...;`
  - `uint32 checksum_depth = ...;` (`0` = omitted; `K` = top-$K$ levels per side; `UINT32_MAX` = full book)
- **Canonical hash layout**: Serialize little-endian `(int64 price, int64 size)` for the top `min(depth, BidLevels())` bids (descending), sentinel `(0, 0)`, then top `min(depth, AskLevels())` asks (ascending).
- **Exact coverage boundaries (no hidden gaps)**:
  - **Spatial coverage**: A top-$K$ checksum (`checksum_depth = K`) detects silent divergence **only within the top $K$ bid and ask price levels**; corruption below level $K$ (or orphaned deeper levels outside top-$K$) is undetected under top-$K$ checks unless full-book verification (`checksum_depth = UINT32_MAX`) is used. Production profiles can pair frequent top-$K$ checks (`K = 10` on every $N$th update) with periodic or snapshot-level full-book (`UINT32_MAX`) checksums when full-book parity is required.
  - **Queue/congestion delivery guarantees**: Because `ClientConnection::Enqueue` drops watermarks when `!queue.empty()` and overwrites pending watermarks on new incrementals (`server/publisher.cpp:31-36`), watermarks alone cannot guarantee checksum delivery under active load. Attaching checksums inside `Simulator::GenerateIncremental` every $N$ sequence numbers (`seq % checksum_every_n == 0`) and on every `Snapshot` ensures every delivered incremental window or backpressure `Snapshot` reset carries a checksum.
  - **Transport caveat**: Even with generation-side `Watermark` heartbeats every `250 ms` (`server/market_data_service.cpp:245-260`) and `Incremental` checksums every $N$ generated events, transport backpressure (TCP send-buffer buildup or saturated `window_`) delays *arrival* arbitrarily; checksums therefore bound divergence detection by **at most $N$ applied updates (or next delivered idle `Watermark` / recovery `Snapshot`)**, never asserting a fixed wall-clock `250 ms` delivery guarantee under transport congestion.
- **Client rule (`ApplyEngine`)**: After applying a checksum-bearing `Incremental`, `Snapshot`, or matching-`seq` `Watermark`, compute local CRC32C over `checksum_depth` levels and emit `ResyncRequest(reason="CHECKSUM_MISMATCH", last_seq_seen=state.last_seq)` on mismatch (subject to bounded retry escalation).

### 2. Server-backed disambiguation of the 4 liveness states & zero-rate prerequisite

- **Zero-rate source prerequisite**: Mark `InstrumentDefinition.updates_per_sec` `optional` in `proto/mdd.proto` (matching PR #2's `volatility` fix) so `has_updates_per_sec()` distinguishes unset (`default_updates_per_sec`) from explicit `updates_per_sec = 0` (**idle-source mode**: `RunInstrumentLoop` publishes baseline snapshot + periodic `250 ms` `Watermark` heartbeats with zero synthetic incrementals).
- **Why client silence alone cannot attribute liveness faults**: If `AAPL` goes silent on a client's stream while `BTC-USD` remains active or during congestion, client silence alone **cannot** tell whether `RunInstrumentLoop("AAPL")` stalled on the server or downstream queues/TCP/HTTP/2 stalled delivery. Definitive attribution requires combining **server-side progress evidence** with **client callback instrumentation**:

| Condition | Server-side observable evidence (`RunInstrumentLoop` + `ClientConnection`) | Client-side observable evidence (`ClientSession`) | Definitive attribution & action |
| --- | --- | --- | --- |
| **Quiet healthy instrument** (`updates_per_sec = 0`) | `last_loop_tick_steady_ns[id]` advances monotonically every `250 ms`; emits `Watermark` (`queues_[id]` empty when uncongested). | `Watermark` frames refresh `last_rx_steady_ns[id]` when transport is uncongested; callback idle. | Healthy idle instrument; zero stall alarms. |
| **Stalled publisher** (`RunInstrumentLoop` deadlocked or starved) | **`now - last_loop_tick_steady_ns[id]` exceeds stall threshold** (server exports `mdd_instrument_loop_stall_seconds{instrument}` via `/metrics` and optional control status). | `last_rx_steady_ns[id]` expires (`> instrument_stall_timeout_ms`) while `Pong` stays healthy and callback is idle. | **Publisher stall** confirmed by non-advancing server loop timestamp. |
| **Congested subscriber / transport** (slow reader, saturated `window_`, or TCP backpressure) | **`last_loop_tick_steady_ns[id]` is healthy**, while `queues_[id]` is non-empty, `window_` is full (`sent_ - consumed_ >= window_`), or writer is blocked in gRPC `Write()`. | `last_rx_steady_ns[id]` gaps occur only alongside rising delivery lag / unacked receipts or writer backpressure. | **Downstream congestion**, not a stalled publisher. Server metrics distinguish client backlog from server hang. |
| **Blocked user callback** (`on_incremental` / `on_snapshot`) | Server loop is healthy; `queues_[id]` fills until `window_` blocks writer. | **`in_callback_since_steady_ns != 0`** exceeds callback threshold inside `HandleServerMessage` (`client/client_session.cpp:287`), blocking `Read()` for both market data and `Pong`. | **Client callback stall** (`CLIENT_CALLBACK_BLOCKED`) identified locally via callback timer rather than blaming server or transport. |

---

## Part II: Fan-Out Fairness, Transport Bufferbloat, and BBO Disagreement (Separate PR B)

### 1. Per-instrument rotating fan-out dispatch (`Publisher::PublishIncremental`)

In `Publisher::PublishIncremental` (`server/publisher.cpp:239-262`):
- **Empty-target guard**: Check `if (targets.empty()) return;` **after** looking up `clients_` under `mu_` (because all entries in `subscribers` may disconnect between `SubscribersFor()` at line 239 and `clients_.find()` at line 251!). Never compute `% targets.size()` on an unchecked `targets` vector.
- **Per-instrument cursor (not global)**: Store an atomic or `publish_mu_`-guarded cursor **per instrument** (`fanout_cursor_[instrument_id]`), rotating `targets[(i + offset) % targets.size()]` via `offset = cursor++ % targets.size()`. A single shared global cursor across $M$ lockstep instruments against $N$ clients with common factors ($\gcd(M, N) > 1$) can pin specific `(instrument, client)` pairs in persistent trailing ranks.
- **Honest scope**: Rotating enqueue order removes `unordered_set` iteration bias only; writer-thread scheduling, protobuf encoding, HTTP/2 flow control, TCP socket buffering, and client wakeup latency still contribute to delivery skew. Measure empirical per-rank `p50`/`p95`/`p99` and max-min rank spread rather than asserting an unjustified $\pm 10\%$ threshold.

### 2. Transport bufferbloat ablation & BBO state-disagreement telemetry

- Add `--http2_bdp_probe <0|1>`, `--http2_lookahead_bytes <n>`, and Linux `TCP_NOTSENT_LOWAT` socket flags in `mdd_loadtest` / `mdd_server` to isolate transport bufferbloat from `max_inflight`.
- Extend `tools/fanout.h` with **`bbo_disagreement_fraction`** (fraction of `covered_ns` where client `(best_bid_price, best_bid_size, best_ask_price, best_ask_size)` differs from source state) paired with **`mean_bbo_mismatch_episode_ns` / `max_bbo_mismatch_episode_ns`** and optional linear time-integrated mismatch penalty (Maatouk et al. `arXiv:1907.06604`), keeping scalar fraction cleanly distinct from continuous AoII.

---

## Independent evaluation plans

1. **Part I (`Checksum + Liveness`, standalone PR A)**:
   - Verify out-of-band top-$K$ corruption triggers `CHECKSUM_MISMATCH` within $\le N$ applied updates under congestion (and verify documented scope: deep-level mutation outside $K$ requires `checksum_depth = UINT32_MAX` to detect).
   - Fault-inject all four liveness scenarios—explicit `updates_per_sec = 0` idle source (`AAPL` idle while `BTC-USD` runs `1,000/s`), server loop hang (`last_loop_tick_steady_ns`), downstream slow reader / saturated `window_`, and `2s` sleeping callback (`in_callback_since_steady_ns`)—and confirm zero misattribution across server metrics and client alarms.
   - Measure CRC32C CPU overhead at $100$ clients across `checksum_every_n` $\in \{100, 250, 1000\}$ and `checksum_depth` $\in \{10, \text{UINT32\_MAX}\}$.
2. **Part II (`Fairness + TCP + BBO metrics`, standalone PR B)**:
   - Measure 100-client per-rank `delivery_window_ns` across fixed order vs shared global cursor vs per-instrument rotating cursor with multi-instrument streams.
   - Measure `max_inflight=0` `book_age_ns`, `bbo_disagreement_fraction`, and mismatch episode duration across `TCP_NOTSENT_LOWAT` and `GRPC_ARG_HTTP2_BDP_PROBE` settings.
