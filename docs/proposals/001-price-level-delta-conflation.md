# Proposal 001: Price-Level Delta Conflation and Batched Acknowledgements

## Problem statement

In the 64-trial TCP loopback study ([`docs/tcp-windows.csv`](../tcp-windows.csv), [`docs/resources.md`](../resources.md)), capping `max_inflight` at `1` or `4` with a 4-slot per-instrument queue (`slow_4`, 8 runs per configuration over a `3000.06 ms` median window) cut the delayed reader's mean book age from `2,004.70 ms` (`max_inflight=0`) to `3.23 ms` (`max_inflight=1`) and `12.90 ms` (`max_inflight=4`), but introduced two separate overheads:

1. **Full-book snapshot replacement on every overflow (`server/publisher.cpp:271-278`)**: When `ClientConnection::Enqueue` rejects an incremental (`queue.size() >= per_instrument_queue_limit_`), `Publisher::PublishIncremental` builds a full `Snapshot` via `Simulator::BuildSnapshot` and replaces the queue via `EnqueueReset`. On the 80-level synthetic book at `max_inflight=1`, median `payload_bytes` rose from `170.6 kB/s` (`511,816 B` over `3.00 s` at `max_inflight=0`) to `247.5 kB/s` (`742,612 B` over `3.00 s`), with `snapshot_bytes` (`308,778 B` median over `3.00 s`, or `102.9 kB/s`) accounting for `41.58%` of total serialized payload (`40.38%` at `max_inflight=4`; `40.02%` at `max_inflight=16`). Full snapshots scale linearly in total depth ($O(L)$) rather than in touched price levels ($O(K_{\text{touched}})$).
2. **Per-message reverse-path acknowledgements (`client/client_session.cpp:290-294`)**: `ClientSession::Run()` enqueues a `ClientMsg.consumed_through` frame for **every** incoming snapshot, incremental, or watermark. At `max_inflight=1`, the four clients received a median of `9,500` incremental frames (`3,166.6/s`) plus `500` snapshot samples (`166.7/s`)—`3,333.27` incremental+snapshot frames/s before counting any watermarks—contributing to `loopback_tx_bytes` doubling from `551.3 kB/s` (`max_inflight=0`) to `1,105.7 kB/s` (`max_inflight=1`) and `cpu_ms / wall_ms` rising from `21.51%` to `42.95%`.

Server-side payload bloat (full-book snapshots) and client-side control traffic (`consumed_through` frequency) are evaluated as **two independent experiments (Experiment A and Experiment B)** before testing both together.

## Research context

- **Costa, Codreanu, & Ephremides ([arXiv:1506.08637](https://arxiv.org/abs/1506.08637), *On the Age of Information in Status Update Systems with Packet Management*)**: Analyzes Poisson arrival / exponential service-time ($M/M/1/2^*$-style) queues where replacing a waiting packet improves freshness when updates are self-contained (idempotent). Order book increments violate self-contained idempotency because incrementals form a causal `prev_seq -> seq` chain, and full-snapshot replacement inflates payload size proportionally to depth $L$.
- **CME Group MDP 3.0 Conflated TCP**: Production conflated feeds coalesce per-level deltas over congestion intervals only across strictly contiguous sequences, falling back to snapshot recovery whenever continuity is uncertain.

---

## Experiment A: Strict-Continuity Price-Level Delta Conflation (`ClientConnection`)

### Continuity invariants

Merging `seq = 101` (bid) and `seq = 103` (bid) while `seq = 102` (ask) was lost into `[prev_seq=100, seq=103]` would silently conceal missing ask state. Conflation inside `ClientConnection::Enqueue` (`server/publisher.cpp`) must enforce **all five** invariants, falling back to `EnqueueReset(Snapshot)` otherwise:

1. **Strict sequence continuity across every merged incremental**:
   - Track `bool gap_since_tail` per instrument queue in `ClientConnection`, set whenever an incremental is suppressed or rejected without queue replacement.
   - Incoming incremental `B` merges into queued tail `A` (`queues_[instrument_id].messages.back()`) **only if** `!gap_since_tail && B.prev_seq() == A.seq() && B.seq() > A.seq()` (with `A` itself contiguous and unmerged `B` satisfying `B.seq() - B.prev_seq() == 1`).
2. **Authoritative queue `generation` check**:
   - `ClientConnection::PopNext` stamps `msg->set_generation(pending.generation)` only at dequeue time (`server/publisher.cpp:115`), leaving queued message `generation()` fields unset (`0`). Coalescing therefore validates against the subscription queue's authoritative `pending.generation` for matching `instrument_id`, rather than comparing queued message fields. Any `EnqueueReset` updating `pending.generation` (`server/publisher.cpp:63`) clears prior deltas.
3. **Snapshot fallback on unmergeable state or budget limit**:
   - Fall back to `EnqueueReset(Snapshot)` whenever `!gap_since_tail` is false, `queues_[instrument_id]` lacks a tail `Incremental`, `B.prev_seq() != A.seq()`, unique conflated deltas exceed $\alpha \cdot L_{\text{book}}$ (e.g., $\alpha = 0.5$), or the client did not advertise `"delta_conflation"` in `ClientHello.capabilities`.
4. **Causal ordering of `DELTA_OP_CLEAR`**:
   - Maintain per-side state (`bool has_clear[2]` and `std::map<int64_t, mdd::LevelDelta> post_clear[2]`). Receiving `DELTA_OP_CLEAR` clears `post_clear[side]` and sets `has_clear[side] = true`. When emitting merged `updates`, emit `DELTA_OP_CLEAR` **before** all surviving `post_clear[side]` entries so pre-`CLEAR` mutations never survive and post-`CLEAR` mutations are never reordered before `CLEAR`.
5. **Independent book oracle verification**:
   - Validate merged batches atomically via `common::ValidUpdates` before mutation and assert exact level equality against an independent non-conflated `server::OrderBook` oracle across contiguous, `CLEAR`, and gap-injected sequences.

---

## Experiment B: Serialized, Timer-Bounded Batched Acknowledgements (`ClientSession`)

### Requirements driven by `ClientSession` and `ClientConnection`

1. `ClientSession::Run()` uses blocking `grpc::ClientReaderWriter::Read(&incoming)` (`client/client_session.cpp`), so an idle-before-blocking check cannot detect pauses without stalling small `max_inflight` windows; an explicit bounded timer (`max_ack_delay_ms`) is required.
2. `ClientConnection::Acknowledge(uint64_t through)` (`server/publisher.cpp:80-86`) rejects duplicate or regressive receipts (`through <= consumed_ || through > sent_`), causing `MarketDataServiceImpl` (`server/market_data_service.cpp:111-112`) to return a non-fatal `StreamError` (`INVALID_RECEIPT`) while leaving the stream open and advancing zero window credits. Concurrent threshold and timer flushes must therefore be serialized so they never emit duplicate or out-of-order values.
3. `ClientConnection` resets `sent_` (`delivery_id` starting at `1`) on every new connection (`server/publisher.cpp:116`). **All client ACK state (`latest_delivery_id`, `last_acked_delivery_id`, `unacked_count`) and any pending flush timer must therefore reset on every new stream connection**; carrying an old `last_acked_delivery_id` across reconnects would suppress receipts for new `delivery_id`s up to that watermark and stall the new stream's flow-control window.

### Proposed design

1. Guard `(uint64_t latest_delivery_id, uint64_t last_acked_delivery_id, uint32_t unacked_count, bool connected)` under one mutex (`ack_mu_`) shared by the read loop and a lightweight flush timer (`ack_flush_thread_` + `ack_cv_`).
2. Reset all ACK counters and cancel pending flush work on stream setup/disconnect (`WriteCurrentSubscriptions` / disconnect cleanup).
3. Serialize emission inside `FlushAckLocked()` (holding `ack_mu_` across checking `latest_delivery_id > last_acked_delivery_id`, advancing `last_acked_delivery_id = latest_delivery_id`, clearing `unacked_count = 0`, and pushing `consumed_through` to `outbound_queue_`).
4. Trigger `FlushAckLocked()` when `unacked_count >= std::max(1u, options_.max_inflight / 2)`, when `max_ack_delay_ms` expires, or immediately before sending a `ResyncRequest` or shutting down.

---

## Evaluation plan

1. **Experiment A — Conflation correctness & payload reduction** (1:1 ACKs held constant):
   - Assert exact book parity against a raw `OrderBook` oracle and mandatory snapshot recovery when intermediate sequence `102` is dropped between `101` and `103`.
   - Sweep `levels_per_side` $\in \{40, 250, 1000\}$ and `max_inflight` $\in \{1, 4, 16\}$ (`tools/recovery_study.py`, 5 ms delay); accept conflation if `snapshot_bytes` drops $>80\%$ at $L \ge 250, \text{max\_inflight}=4$ without regressing `book_age_ns` or introducing `errors`.
2. **Experiment B — Batched ACK overhead & reconnect safety** (snapshot resets held constant):
   - Sweep `max_inflight` $\in \{4, 16, 32\}$ and `max_ack_delay_ms` $\in \{1, 5, 20\}$ across continuous load, idle pauses, and reconnects; verify zero `INVALID_RECEIPT` errors, clean window progress after reconnect, and reduced `loopback_tx_bytes` / `cpu_ms` at `max_inflight >= 4`.
3. **Combined Evaluation**: Combine Experiment A and Experiment B only after both pass independently.
