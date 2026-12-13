# Proposal 001: Price-Level Delta Conflation and Batched Acknowledgements

## Problem statement

In the 64-trial TCP loopback study ([`docs/tcp-windows.csv`](../tcp-windows.csv), [`docs/resources.md`](../resources.md)), capping `max_inflight` at 1 or 4 with a 4-slot queue cut the delayed reader's mean book age from `2,004.70 ms` to `3.23 ms` (`max_inflight=1`) and `12.90 ms` (`max_inflight=4`), but imposed two high fixed overheads:

1. **Full-book snapshot replacement on every overflow (`server/publisher.cpp:271-278`)**: When `ClientConnection::Enqueue` rejects an incremental (`queue.size() >= per_instrument_queue_limit_`), `Publisher::PublishIncremental` generates a full snapshot via `Simulator::BuildSnapshot` and replaces the instrument's queue via `EnqueueReset`. On the 80-level synthetic book, serialized server payload rose from `170.6 kB/s` (`max_inflight=0`) to `247.5 kB/s` (`max_inflight=1`), with snapshot bytes accounting for ~41% of total payload (`308 kB/s` median snapshot rate in `tcp-windows.csv`). At production depths ($500\text{–}5{,}000$ levels/side), copying and serializing the full book on every slow-consumer overflow scales linearly in book depth ($O(L)$) rather than in the number of changed levels ($O(K_{\text{touched}})$).
2. **1:1 reverse-path acknowledgements (`client/client_session.cpp:290-294`)**: `ClientSession::Run()` enqueues a separate `ClientMsg.consumed_through` frame for **every** incoming snapshot, incremental, or watermark. Across 4 clients on 1,000 updates/s, this added ~10,000 reverse-path RPC writes/s, contributing to loopback traffic doubling (`551.3 kB/s -> 1,105.7 kB/s`) and process CPU nearly doubling (`21.51% -> 42.95%`).

## Research foundation and why naive AoI replacement breaks here

- **Costa, Codreanu, & Ephremides ([arXiv:1506.08637](https://arxiv.org/abs/1506.08637), *On the Age of Information in Status Update Systems with Packet Management*)** and **Yates et al. ([arXiv:2007.08564](https://arxiv.org/abs/2007.08564))**: Replacing a waiting packet in an $M/M/1/2^*$ queue minimizes AoI when (a) each message is self-contained (idempotent) and (b) replacement messages have identical service cost. Order book deltas violate both assumptions: incrementals form a causal `prev_seq -> seq` chain, and replacing queued deltas with a full snapshot inflates message size by $13\times\text{–}18\times$ at 80 levels (and $100\times\text{–}1{,}000\times$ on deep books), turning service time into an $M/G/1/2^*$ penalty under congestion.
- **Maatouk, Kriouile, Assaad, & Ephremides ([arXiv:1907.06604](https://arxiv.org/abs/1907.06604), *The Age of Incorrect Information*)**: Standard AoI treats any unapplied update identically, whether it modified level 39 or the inside bid/ask. Conflating touched `(side, price)` levels preserves exact state transitions per touched level at $O(K_{\text{touched}})$ bytes instead of $O(L)$ bytes, optimizing information correctness per transmitted byte.
- **CME Group MDP 3.0 Conflated TCP (`SnapshotFullRefreshTCP`)**: Production conflated feeds batch and overwrite per-level changes over congestion intervals rather than dumping full snapshots on every queue stall.

## Proposed design

### 1. Per-client unsent-tail price-level conflation (`ClientConnection`)

`proto/mdd.proto` already defines `Incremental.updates` as `repeated LevelDelta updates = 4;`. Because `ClientConnection::queues_[instrument_id]` holds **unsent** messages before `PopNext` removes them:

1. **Coalesce instead of dropping**: When `queue` holds at least one unsent `Incremental` and is at `per_instrument_queue_limit_` (or when `window_` is saturated so unsent tail accumulates), merge the newest `Incremental` into the tail `Incremental` inside `ClientConnection`:
   - Preserve `tail.prev_seq` as the conflated interval's base sequence and update `tail.seq = incoming.seq` and `tail.server_timestamp_ns = incoming.server_timestamp_ns`.
   - Maintain a per-`(side, price)` last-writer-wins map for the pending conflated `Incremental` (`UPSERT` overwrites prior `UPSERT`/`REMOVE`; `REMOVE` overwrites prior `UPSERT`; `CLEAR` clears prior deltas on that side and becomes the first entry for that side).
2. **Bounded snapshot fallback**: Only fall back to `EnqueueReset(Snapshot)` if:
   - The number of unique conflated `(side, price)` entries exceeds a configured threshold $\alpha \cdot L_{\text{book}}$ (e.g., $\alpha = 0.5$, where a snapshot becomes smaller/cheaper than a large multi-delta batch), or
   - A `Snapshot` (`SIMULATED_RESET` or `CLIENT_RESYNC`) supersedes the queue, or
   - The client has not advertised `"delta_conflation"` capability in `ClientHello.capabilities`.
3. **Sequence validation (`common/feed_validation.h`)**:
   - Currently `common::Follows` (`common/feed_validation.h:9-12`) hard-requires `message.seq() - last_seq == 1`.
   - For conflated batches (explicitly marked `bool conflated = 6;` on `Incremental` or negotiated via `"delta_conflation"` capability), validate `message.prev_seq() == last_seq && message.seq() > last_seq`. Non-conflated increments preserve the strict `seq - last_seq == 1` check.
   - Note on `ApplyEngine` atomicity: `common::ValidUpdates` already validates every `LevelDelta` in the batch before `OrderBookView::ApplyIncremental` mutates any level, ensuring multi-delta conflated messages never leave a half-applied book on validation failure.

### 2. Batched consumer acknowledgements (`ClientSession`)

Instead of calling `Enqueue(consumed_through)` after every received data frame:

- Track `unacked_count` and `last_delivery_id` on the read loop in `ClientSession::Run()`.
- Flush `consumed_through(last_delivery_id)` when:
  1. `unacked_count >= std::max(1u, options_.max_inflight / 2)` (halving reverse-path ACK frames at `max_inflight = 4`, reducing by $8\times$ at `max_inflight = 16`), or
  2. `Read()` returns no immediately buffered follow-up / before blocking when idle, or
  3. Immediately alongside an outgoing `ResyncRequest` (so a gap repair snapshot is never blocked waiting for delivery credit).
- No server change required: `ClientConnection::Acknowledge(through)` (`server/publisher.cpp:80-86`) already supports cumulative monotonic `through` receipts (`consumed_ = through`).

## Failure modes and edge cases

| Edge case | Behavior |
| --- | --- |
| Legacy client without `"delta_conflation"` capability | Falls back to existing `EnqueueReset(Snapshot)` overflow path unchanged. |
| `EnqueueReset(Snapshot)` arrives while conflated tail is pending | `EnqueueReset` clears `queues_[id]` as before; all prior deltas are superseded at `snapshot_seq`. |
| Unsubscribe right after conflation | `Enqueue(kControlChannel, Unsubscribed)` erases `queues_[id]` under `publish_mu_`; stale wire deliveries are rejected by client `generation`. |
| Queue head is an unsent `Snapshot` (e.g., `queue_limit = 1`) | Keep `Snapshot` at head; coalesce follow-up incrementals into a second slot only if allowed, or advance `Snapshot` directly if `queue_limit == 1`. |
| Conflated `Incremental` causes an `INVALID` batch on client | `ValidUpdates` rejects the whole batch atomically before book mutation and emits `ResyncRequest(last_seq)`. |

## Evaluation plan

1. **Correctness**: Add a deterministic `ApplyEngine` + `ClientConnection` unit test applying conflated multi-delta batches across 2,000 generated ticks and asserting byte-identical `OrderBookView == Simulator::BuildSnapshot`.
2. **Efficiency sweep (`tools/recovery_study.py`)**: Compare snapshot-reset vs price-level conflation + batched ACKs across `levels_per_side` $\in \{40, 250, 1000\}$ and `max_inflight` $\in \{1, 4, 16\}$ under 5 ms client delay.
   - **Falsification criteria**: Under $L \ge 250$ and `max_inflight = 4`, conflation must cut `snapshot_bytes` by $>80\%$, lower `payload_bytes` and `cpu_ms` below the snapshot-reset baseline, and maintain $\le$ slow-reader `book_age_ns` with zero `errors`.
