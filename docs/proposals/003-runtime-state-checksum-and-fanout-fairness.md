# Proposal 003: Runtime Book Checksums, Per-Instrument Liveness, and Fan-Out Fairness

## Structural split

This proposal separates into two independent implementation tracks evaluated separately:

- **Part I (Priority — Integrity & Liveness)**: Runtime CRC32C book state verification (`Incremental`, `Snapshot`, `Watermark`) and server-backed per-instrument liveness disambiguation (with explicit zero-rate source support).
- **Part II (Follow-up — Fairness & Transport)**: Per-instrument fan-out cursor rotation (`Publisher::PublishIncremental`), kernel/HTTP/2 bufferbloat controls (`TCP_NOTSENT_LOWAT`, BDP/lookahead tuning), and BBO disagreement telemetry.

## Problem statement

1. **Sequence continuity alone does not prove book correctness**: `ApplyEngine::OnIncremental` validates only `prev_seq == last_seq` (`client/apply_engine.cpp:76`). Valid contiguous sequence numbers cannot detect missing levels, partial mutations, or local state drift. Relying on `Watermark` alone for checksums is also insufficient because `ClientConnection::Enqueue` skips watermarks when the per-instrument queue is non-empty (`server/publisher.cpp:31`) and overwrites any trailing watermark on the next incremental (`server/publisher.cpp:33-35`).
2. **Stream-wide liveness conflates failure modes**: `StreamWatch` (`client/client_session.cpp:14-63`) resets on *any* message (`client/client_session.cpp:277`) and runs user callbacks synchronously on the read thread (`client/client_session.cpp:287`). Active `BTC-USD` traffic masks a stalled publisher on `AAPL`, a slow callback starves `Read()`, and client-side silence alone cannot separate an upstream publisher hang from downstream transport congestion.
3. **No explicit zero-rate idle mode**: `BuildRuntimeConfig` (`server/instrument_config.cpp:22-23`) maps `updates_per_sec == 0` to `default_updates_per_sec` (`100/s`), preventing quiet-healthy (`0 updates/s`) source testing.
4. **Fan-out ordering bias & unisolated transport buffering (`server/publisher.cpp:239-262`)**: `SubscriptionManager::SubscribersFor` copies an `unordered_set` into `targets`, iterating in fixed order every tick, while kernel/HTTP/2 bufferbloat under `max_inflight=0` (`docs/resources.md`) remains unmeasured against `TCP_NOTSENT_LOWAT`.

## Research context

- **Kraken / OKX L2 book checksums**: Embed periodic CRC32 checksums over ordered top-$K$ levels so live clients trigger snapshot recovery on divergence.
- **Aquilina, Budish, & O'Neill ([SSRN 3636323](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=3636323))**, **CloudEx (HotOS '21)**, **DBO (SIGCOMM '23, [arXiv:2303.16139](https://arxiv.org/abs/2303.16139))**, & **Jasper / Onyx (SIGCOMM '25, [arXiv:2402.09527](https://arxiv.org/abs/2402.09527))**: Equalizing subscriber delivery windows requires removing enqueue ordering bias alongside scheduling and transport skew.
- **Maatouk, Kriouile, Assaad, & Ephremides ([arXiv:1907.06604](https://arxiv.org/abs/1907.06604), *Age of Incorrect Information*)**: Weights erroneous state over continuous mismatch duration; pairing scalar BBO disagreement fraction with continuous mismatch episode durations keeps terminology accurate.
- **Cloudflare Engineering (`tcp_notsent_lowat`) & gRPC HTTP/2 socket options**: Bounding unsent kernel socket buffers mitigates bufferbloat under backpressure.

---

## Part I: Runtime State Verification & Server-Backed Liveness

### 1. CRC32C checksum coverage and delivery qualifications (`Incremental`, `Snapshot`, `Watermark`)

Extract Castagnoli CRC32C (`common/recording.cpp:19-32`) into `common/crc32c.h` and add optional fields to `Watermark`, `Incremental`, and `Snapshot` in `proto/mdd.proto`:
- `uint32 book_crc32c = ...;`
- `uint32 checksum_depth = ...;` (`0` = omitted; `K` = top-$K$ levels per side; `UINT32_MAX` = full book)

Hash little-endian `(int64 price, int64 size)` pairs across top `min(depth, BidLevels())` bids (descending), sentinel `(0, 0)`, and top `min(depth, AskLevels())` asks (ascending). Attach checksums every $N$ generated incrementals (`seq % checksum_every_n == 0`), on `Snapshot` resets, and on `250 ms` `Watermark`s.

**Explicit coverage and bound qualifications**:
1. **Persistence & checked-depth assumptions**: An $N$-update detection claim assumes corrupted state **persists until the next checksum verification** and **remains within the checked `checksum_depth` ($K$)**. Corruption overwritten or removed prior to the next checkpoint—or occurring at price levels outside top-$K$—will not trigger `CHECKSUM_MISMATCH` unless full-book verification (`checksum_depth = UINT32_MAX`) is active and preserved across the checkpoint.
2. **Transport latency**: Generating `Watermark`s every `250 ms` (`server/market_data_service.cpp:245-260`) or checksum-bearing `Incremental`s every $N$ ticks does **not** bound wall-clock arrival within `250 ms` under saturated `window_` or TCP backpressure; detection runs when the next checksum-bearing frame actually drains to the client.
3. **Preservation under delta conflation (PR #4 integration)**: When `ClientConnection::Enqueue` coalesces incrementals `[prev_seq + 1 .. tail.seq]` across a checksum boundary `seq_c`, it **must preserve** the tail checkpoint's `book_crc32c` and `checksum_depth` matching `tail.seq` (not drop or keep a stale intermediate checksum), so conflated deliveries still carry exact end-of-batch state verification.

On mismatch after applying a checksum-bearing frame, `ApplyEngine` requests `ResyncRequest(reason="CHECKSUM_MISMATCH", last_seq_seen=state.last_seq)` subject to bounded retry escalation.

### 2. Zero-rate prerequisite & server-backed 4-state liveness attribution

- **Zero-rate source prerequisite**: Mark `InstrumentDefinition.updates_per_sec` `optional` in `proto/mdd.proto` so `has_updates_per_sec()` distinguishes unset (`default_updates_per_sec`) from explicit `updates_per_sec = 0` (**idle-source mode**: baseline snapshot + periodic `250 ms` `Watermark`s).
- **Attribution matrix**: Client silence alone cannot distinguish a stalled generator thread from downstream transport/queue backpressure. Definitive attribution pairs server loop telemetry (`last_loop_tick_steady_ns[id]` exported via `/metrics` as `mdd_instrument_loop_stall_seconds` + optional control status) with client queue/callback timers (`in_callback_since_steady_ns`):

| Condition | Server telemetry | Client telemetry | Attribution & action |
| --- | --- | --- | --- |
| **Quiet healthy instrument** (`updates_per_sec = 0`) | `last_loop_tick_steady_ns[id]` advances every `250 ms`; emits `Watermark`. | `last_rx_steady_ns[id]` refreshed when uncongested; callback idle. | Healthy idle symbol. |
| **Stalled publisher** (`RunInstrumentLoop` hung) | **`now - last_loop_tick_steady_ns[id]` exceeds stall threshold**. | `last_rx_steady_ns[id]` expires while `Pong` is healthy and callback is idle. | **Publisher stall** confirmed via server loop timestamp. |
| **Congested subscriber / transport** | `last_loop_tick_steady_ns[id]` healthy; `queues_[id]` non-empty or `window_` full. | `last_rx_steady_ns[id]` lags alongside ACK window saturation. | **Downstream congestion**, not publisher stall. |
| **Blocked user callback** (`on_incremental` / `on_snapshot`) | `last_loop_tick_steady_ns[id]` healthy; `queues_[id]` fills to `window_`. | **`in_callback_since_steady_ns`** exceeds callback threshold inside `HandleServerMessage`. | **Client callback stall** (`CLIENT_CALLBACK_BLOCKED`). |

---

## Part II: Per-Instrument Fan-Out Rotation, Transport Controls & BBO Metrics

1. **Empty-target guard + per-instrument rotation (`Publisher::PublishIncremental`)**:
   - Check `if (targets.empty()) return;` **after** `clients_.find` under `mu_` (subscribers can unregister after `SubscribersFor`).
   - Rotate using a per-instrument cursor `fanout_cursor_[instrument_id]` (`targets[(i + offset) % targets.size()]`) rather than one shared global cursor, avoiding lockstep modulo pinning when multiple instruments publish in fixed cadence across $N$ subscribers.
   - Recognize that enqueue rotation addresses only `unordered_set` iteration order bias; OS scheduler preemption, encoding cost, flow control, TCP buffering, and client processing also drive `delivery_window_ns` skew.
2. **Transport bufferbloat flags & BBO disagreement telemetry**:
   - Expose `--http2_bdp_probe`, `--http2_lookahead_bytes`, and `TCP_NOTSENT_LOWAT`.
   - Record `bbo_disagreement_fraction` alongside continuous mismatch episode metrics (`mean_bbo_mismatch_episode_ns`, `max_bbo_mismatch_episode_ns`, and optional linear time-integrated mismatch penalty).

---

## Evaluation plan

1. **Part I (`Checksum + Liveness`, PR A)**:
   - Inject persistent top-$K$ corruption (caught within $\le N$ applied updates), deep-level corruption outside top-$K$ (verifying documented `UINT32_MAX` requirement), and conflation-merged checksum preservation across PR #4 batches.
   - Fault-inject all four liveness scenarios (`updates_per_sec = 0`, generator stall, `window_` backpressure, `2s` user callback sleep) and measure CRC32C CPU overhead at 100 subscribers.
2. **Part II (`Fairness + TCP + BBO metrics`, PR B)**:
   - Measure 100-subscriber rank medians/tails under fixed order, global cursor, and per-instrument cursor on multi-instrument streams, plus slow-reader `book_age_ns` and BBO mismatch episodes across socket/HTTP/2 settings.
