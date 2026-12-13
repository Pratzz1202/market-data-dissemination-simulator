# Proposal 003: Runtime Book Checksums, Per-Instrument Liveness, and Fan-Out Fairness

## Problem statement

Four protocol and transport gaps remain open in the live streaming path:

1. **No runtime detection of silent state divergence**: `ApplyEngine::OnIncremental` validates only `prev_seq == last_seq` (`client/apply_engine.cpp:76`). As shown by the historical depth-truncation bug (`docs/design.md`, `tests/test_integration.cpp:362-386`), contiguous sequence numbers cannot detect missing levels or state drift in live sessions — `mdd_replay` catches same-sequence snapshot disagreements offline, but live clients have no checksum verification.
2. **Stream-wide liveness masks per-instrument stalls (`client/client_session.cpp:14-63`, `docs/protocol.md:65-66`)**: `StreamWatch` cancels the RPC only if *no* message arrives across the entire stream for `read_timeout_ms`. A busy symbol (`BTC-USD` at `2,000/s`) or a healthy `Pong` completely masks a stalled instrument (`AAPL` silent for minutes).
3. **Deterministic fan-out ordering bias (`server/publisher.cpp:239-262`)**: `SubscriptionManager::SubscribersFor` copies `std::unordered_set<std::string>` into a vector, and `Publisher::PublishIncremental` enqueues to `targets` in that fixed iteration order on every tick — systematically giving earlier hash-bucket entries lower `delivery_window_ns` rank than tail entries.
4. **Transport bufferbloat without explicit HTTP/2 or socket watermark tuning (`docs/resources.md:11-14`)**: Over TCP loopback with `max_inflight=0`, gRPC writes completed into HTTP/2 and kernel buffers until client 0 fell `2,004.70 ms` behind with zero application queue overflows. Neither gRPC HTTP/2 BDP/lookahead bounds nor Linux `TCP_NOTSENT_LOWAT` have been isolated against `max_inflight`.

## Research foundation

- **Aquilina, Budish, & O'Neill ([SSRN 3636323](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=3636323), *QJE* 2022)** and **Budish, Cramton, & Shim (*QJE* 2015, *The High-Frequency Trading Arms Race*)**: Sub-10-microsecond delivery and staleness asymmetries allow faster consumers to pick off stale quotes, imposing an estimated ~0.5 bps liquidity tax in message-level exchange data.
- **CloudEx (HotOS '21), DBO (SIGCOMM '23, [arXiv:2303.16139](https://arxiv.org/abs/2303.16139)), & Jasper / Onyx (SIGCOMM '25, [arXiv:2402.09527](https://arxiv.org/abs/2402.09527))**: Equalizing outbound delivery windows (`delivery_window_ns`, already tracked in `tools/fanout.h`) requires removing systematic fan-out ordering bias (rotation/spraying across receivers) and mitigating transport tail stalls.
- **Kraken / OKX L2 book checksums**: Production streaming APIs embed periodic CRC32 checksums over the top $K$ bid/ask price-size pairs so live feed handlers verify exact state agreement (and resync immediately on mismatch) without waiting for offline replay.
- **Maatouk et al. ([arXiv:1907.06604](https://arxiv.org/abs/1907.06604), *Age of Incorrect Information*)**: Quantifies how long a consumer holds *erroneous* state (e.g., wrong BBO price/size) rather than just elapsed timestamp age.
- **Cloudflare Engineering (*Optimizing HTTP/2 prioritization with BBR and tcp_notsent_lowat*, 2018)** & gRPC HTTP/2 arguments (`GRPC_ARG_HTTP2_BDP_PROBE`, `GRPC_ARG_HTTP2_STREAM_LOOKAHEAD_BYTES`): Bounding unsent kernel socket buffers (`TCP_NOTSENT_LOWAT`) and disabling automatic HTTP/2 BDP window inflation prevents bufferbloat from burying fresh messages behind stale queues.

## Proposed design

### 1. Periodic CRC32C book checksums on `Watermark` and `Snapshot`

`common/recording.cpp:19-32` already implements a table-driven Castagnoli CRC32C (`Extend`).

- Extract `common/crc32c.h` so `Simulator`, `ApplyEngine`, and `RecordReader` share the same CRC32C primitive.
- Add optional additive fields to `Watermark` (`proto/mdd.proto:115-118`):

```protobuf
message Watermark {
  string instrument_id = 1;
  uint64 seq = 2;
  uint32 book_crc32c = 3;     // CRC32C over top-K (or full) bids then asks at seq
  uint32 checksum_depth = 4;  // 0 = omitted; UINT32_MAX = full book
}
```

- **Hash input layout**: Little-endian `(uint64 price, uint64 size)` pairs for top `K` bids (descending) followed by sentinel `0, 0`, then top `K` asks (ascending) — deterministic across architectures with zero string formatting overhead.
- **Client rule (`ApplyEngine::OnWatermark`)**:
  - If `watermark.seq() > state.last_seq` or `!state.has_seq`: existing `WATERMARK_GAP` -> `ResyncRequest`.
  - If `watermark.seq() == state.last_seq` and `watermark.checksum_depth() > 0`: compute local CRC32C over top `checksum_depth` levels; on mismatch, emit `ResyncRequest(reason="CHECKSUM_MISMATCH", last_seq_seen=state.last_seq)`.
  - If `watermark.seq() < state.last_seq`: ignore (stale watermark cannot compare against a newer local book).

### 2. Per-instrument watermark liveness (`ApplyEngine` + `ClientSession`)

- Server already emits per-instrument `Watermark` every 250 ms (`server/market_data_service.cpp:245-260`).
- Track `last_rx_steady_ns` per subscribed instrument in `ClientSession` (updated on every valid `Snapshot`, `Incremental`, or `Watermark` for that instrument's current `generation`).
- Expose an optional `instrument_stall_timeout_ms` (e.g., `1000 ms`, `>= 4x` heartbeat): `StreamWatch` checks per-instrument expiry on its wakeups and either triggers `ResyncRequest(reason="INSTRUMENT_STALL")` or cancels/alerts if the instrument has gone silent while another instrument keeps the stream busy.

### 3. Fair fan-out permutation (`Publisher::PublishIncremental`)

- Maintain an atomic or per-instrument rotating index `uint64_t fanout_cursor` in `Publisher::PublishIncremental` (`server/publisher.cpp:262`).
- Iterate `targets[(i + offset) % targets.size()]` (where `offset = fanout_cursor++ % targets.size()`), rotating which client receives each sequential update first.
- Zero extra allocation (`O(1)` index shift); eliminates persistent rank-0 vs rank-$(N-1)$ delivery advantage without delaying fast readers.

### 4. Transport buffering ablation and BBO Age-of-Incorrect-Information (AoII)

- Add `--http2_bdp_probe <0|1>`, `--http2_lookahead_bytes <n>`, and Linux `TCP_NOTSENT_LOWAT` socket mutator flags in `mdd_loadtest` to isolate kernel + HTTP/2 bufferbloat vs `max_inflight`.
- Extend `tools/fanout.h` to record **BBO divergence duration (AoII)**: the fraction of `covered_ns` during which a client's `(best_bid_price, best_bid_size, best_ask_price, best_ask_size)` differs from the source book at the same wall-clock instant, separated from deep-book-only staleness.

## Failure modes and edge cases

| Edge case | Mitigation |
| --- | --- |
| Watermark sent when queue is non-empty (`Enqueue` skips watermark) | CRC32C piggybacked only on emitted watermarks (`seq == current_seq`); idle/lossy feeds emit watermarks when queue drains. |
| Client receives watermark at `seq < last_seq` due to reconnect or race | Strict `watermark.seq() == state.last_seq` equality guard prevents false `CHECKSUM_MISMATCH`. |
| Low-rate instrument configured with custom rate or intentional pause | `instrument_stall_timeout_ms` defaults to `0` (opt-in) or `>= 4 * heartbeat` (`1,000 ms`) since server publishes watermarks every `250 ms` regardless of `updates_per_sec`. |
| Checksum mismatch storm if generator diverges structurally | Apply existing `max_invalid_snapshot_retries` / resync storm guard or surface `CHECKSUM_MISMATCH` metric counter. |

## Evaluation plan

1. **Silent corruption test**: Mutate one client level out-of-band after baseline snapshot (preserving `seq`); verify `ApplyEngine::OnWatermark` detects `CHECKSUM_MISMATCH` within 250 ms and repairs exact book state.
2. **Masked-stall test**: Stream `BTC-USD` at 1,000/s while pausing `AAPL` server-side; verify `ClientSession` detects `INSTRUMENT_STALL` on `AAPL` despite active `BTC-USD` traffic.
3. **Fan-out fairness & TCP study**:
   - Measure per-client median `applied_ns - first_applied_ns` across 100 clients before vs after rotating `fanout_cursor`.
   - Measure slow-reader `book_age_ns` over TCP loopback with `max_inflight=0` across `TCP_NOTSENT_LOWAT` $\in \{4096, 16384, \text{off}\}$ and `GRPC_ARG_HTTP2_BDP_PROBE` $\in \{0, 1\}$.
   - **Falsification criteria**: Rotating fan-out must equalize per-client rank means within noise ($\pm 10\%$); checksum overhead on 250 ms watermarks must add `< 0.5%` CPU at 100 clients.
