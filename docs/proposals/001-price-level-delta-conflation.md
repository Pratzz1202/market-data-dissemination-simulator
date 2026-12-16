# Proposal 001: Price-Level Delta Conflation and Batched Acknowledgements (Split Experiments)

## Problem statement

In the 64-trial TCP loopback study ([`docs/tcp-windows.csv`](../tcp-windows.csv), [`docs/resources.md`](../resources.md)), capping `max_inflight` at `1` or `4` with a 4-slot per-instrument queue (`slow_4`, 8 runs per configuration over a `3000.06 ms` median window) cut the delayed reader's mean book age from `2,004.70 ms` (`max_inflight=0`) to `3.23 ms` (`max_inflight=1`) and `12.90 ms` (`max_inflight=4`), but introduced two distinct overheads:

1. **Full-book snapshot replacement on every overflow (`server/publisher.cpp:271-278`)**: When `ClientConnection::Enqueue` rejects an incremental (`queue.size() >= per_instrument_queue_limit_`), `Publisher::PublishIncremental` builds a full `Snapshot` via `Simulator::BuildSnapshot` and replaces the queue via `EnqueueReset`. On the 80-level synthetic book at `max_inflight=1`, median `payload_bytes` rose from `170.6 kB/s` (`511,816 B` over `3.00 s` at `max_inflight=0`) to `247.5 kB/s` (`742,612 B` over `3.00 s`), with `snapshot_bytes` (`308,778 B` median over `3.00 s`, or `102.9 kB/s`) accounting for `41.58%` of total serialized payload (`40.38%` at `max_inflight=4`; `40.02%` at `max_inflight=16`). Copying and serializing the full book scales linearly in total depth ($O(L)$) rather than in touched price levels ($O(K_{\text{touched}})$).
2. **Per-message reverse-path acknowledgements (`client/client_session.cpp:290-294`)**: `ClientSession::Run()` enqueues a `ClientMsg.consumed_through` frame for **every** incoming snapshot, incremental, or watermark. At `max_inflight=1`, the four subscribers received a median of `9,500` incremental frames (`3,167/s`) plus `500` snapshot samples (`167/s`)—`~3,333` incremental+snapshot frames/s before counting any delivered watermarks—and emitted one reverse-path `consumed_through` RPC frame per data message, contributing to `loopback_tx_bytes` doubling from `551.3 kB/s` (`max_inflight=0`) to `1,105.7 kB/s` (`max_inflight=1`) and `cpu_ms / wall_ms` rising from `21.51%` to `42.95%`.

Because server-side payload bloat (full-book snapshots) and client-side control traffic (`consumed_through` frequency) are independent mechanisms, this proposal **splits them into two separate experiments (Experiment A and Experiment B)** evaluated independently before testing them together.

## Research foundation and constraints

- **Costa, Codreanu, & Ephremides ([arXiv:1506.08637](https://arxiv.org/abs/1506.08637), *On the Age of Information in Status Update Systems with Packet Management*)**: Analyzes Poisson arrival / exponential service-time ($M/M/1/2^*$-style) queues where replacing a waiting packet improves freshness because updates are self-contained (idempotent). Order book increments break that premise: incrementals form a causal `prev_seq -> seq` chain (so skipping an unmerged sequence silently corrupts state), and replacing them with full snapshots inflates message bytes linearly in depth $L$. *(Exponential service-time models in that work do not assume bounded general service cost; empirically here, full-snapshot replacement expands payload by `41.58%` even on 80 levels.)*
- **CME Group MDP 3.0 Conflated TCP**: Production conflated feeds batch per-level changes over congestion intervals only across strictly contiguous updates, falling back to snapshot recovery whenever continuity is uncertain.

---

## Experiment A: Strict-Continuity Price-Level Delta Conflation (`ClientConnection`)

### Why naive `(prev_seq, seq)` bridging is unsafe

Conflation **cannot** simply set `tail.prev_seq` to the oldest queued update and `tail.seq` to the newest arrived update without verifying every intermediate sequence:

Suppose client state is at `seq = 100`:
- `seq = 101`: queued bid update
- `seq = 102`: **lost** ask update (e.g., dropped by `--drop_every_n` or unqueued)
- `seq = 103`: incoming bid update

If `101` and `103` were merged into a single batch claiming `prev_seq = 100` and `seq = 103`, a client accepting `prev_seq == last_seq && seq > last_seq` would apply both bid updates and **silently lose the ask mutation at `102` forever**.

### Mandatory invariants for conflating two incrementals

Conflation inside `ClientConnection::Enqueue` (`server/publisher.cpp`) must hold **all five** conditions below; otherwise it must refuse to merge and fall back to `EnqueueReset(Snapshot)`:

1. **Strict sequence continuity across every merged incremental**:
   - The tail entry in `queues_[instrument_id].messages` must be an unsent `Incremental`, AND no sequence was dropped/skipped since that tail was enqueued (track a `bool gap_since_tail` on `queues_[instrument_id]`, set whenever an incremental is suppressed or dropped without resetting the queue).
   - Incoming incremental `B` may merge into queued tail `A` **if and only if** `!gap_since_tail && B.prev_seq() == A.seq() && B.seq() > A.seq()` (with `A` itself built solely from contiguous increments and each unmerged arriving `B` satisfying `B.seq() - B.prev_seq() == 1`).
2. **Identical `instrument_id` and authoritative queue `generation`**:
   - Note that queued messages inside `queues_[instrument_id].messages` leave `msg.generation()` unset until `ClientConnection::PopNext` stamps `msg->set_generation(pending.generation)` at dequeue time (`server/publisher.cpp:115`). Comparing `tail_msg.generation() == incoming_msg.generation()` would therefore compare two unset `0` values!
   - Coalescing must verify against the subscription queue's authoritative `pending.generation` (requiring matching `instrument_id`, active subscription entry, and non-zero matching target `generation` matching `pending.generation`). Any `EnqueueReset` with a new generation updates `pending.generation` (`server/publisher.cpp:63`) and clears prior deltas rather than merging across generations.
3. **Snapshot fallback whenever continuity cannot be established**:
   - If `!gap_since_tail` is violated, `queues_[instrument_id]` is empty/starts only with a `Snapshot` (and `queue_limit == 1`), `B.prev_seq() != A.seq()`, or unique conflated deltas exceed $\alpha \cdot L_{\text{book}}$ (e.g., $\alpha = 0.5$), `Publisher` falls back to `EnqueueReset(Snapshot)` unchanged.
   - Any client that does not advertise `"delta_conflation"` in `ClientHello.capabilities` keeps the legacy `seq - last_seq == 1` check in `common::Follows` (`common/feed_validation.h:9-12`) and uses `EnqueueReset(Snapshot)`.
4. **Causal ordering preservation for `DELTA_OP_CLEAR`**:
   - Maintain per-side state (`bool has_clear[2]` and `std::map<int64_t, mdd::LevelDelta> post_clear[2]` for Bid/Ask).
   - When a delta has `DELTA_OP_CLEAR` for a side: clear `post_clear[side]` and set `has_clear[side] = true`.
   - When emitting the merged `updates` list for each side: if `has_clear[side]`, emit the `DELTA_OP_CLEAR` entry **before** every entry in `post_clear[side]`; never allow a pre-`CLEAR` `UPSERT` or `REMOVE` to survive `CLEAR`, and never reorder `CLEAR` behind subsequent `UPSERT`/`REMOVE`s.
5. **Independent verification against an authoritative non-conflated book**:
   - Validate merged `updates` atomically with `common::ValidUpdates` before mutation.
   - Verify all unit and fault-injection tests against an independent `server::OrderBook` oracle that applies raw unmerged sequence `[1..N]` deltas and drops zero intermediate updates.

---

## Experiment B: Serialized, Timer-Bounded Batched Consumer Acknowledgements (`ClientSession`)

### Why read-idle-only and unserialized flushes fail

1. `ClientSession::Run()` (`client/client_session.cpp`) calls blocking `grpc::ClientReaderWriter::Read(&incoming)` synchronously, which provides no non-blocking "nothing buffered" signal while healthy. Flushing only on "idle before blocking" would strand up to `max_inflight / 2 - 1` credits across feed pauses.
2. `ClientConnection::Acknowledge(uint64_t through)` (`server/publisher.cpp:80-86`) strictly rejects duplicate or regressive receipts (`through <= consumed_ || through > sent_`), causing `MarketDataServiceImpl` (`server/market_data_service.cpp:111-112`) to emit `INVALID_RECEIPT` and break the stream. If a timer thread and the read thread flush concurrently without serialization, two threads can race to emit duplicate or out-of-order `consumed_through` values!

### Proposed ACK batching design

Run Experiment B independently from Experiment A (keeping existing snapshot resets enabled):

1. Protect all acknowledgement state `(uint64_t latest_delivery_id, uint64_t last_acked_delivery_id, uint32_t unacked_count)` under a dedicated mutex (`ack_mu_`) shared between the read loop and a lightweight flush timer (`ack_flush_thread_` + `ack_cv_`).
2. Inside one serialized helper `FlushAckLocked()` (hold `ack_mu_` across updating `last_acked_delivery_id` AND pushing `ClientMsg.consumed_through` onto `outbound_queue_` under `queue_mu_`, ensuring strict FIFO monotone emission):
   - Only emit when `latest_delivery_id > last_acked_delivery_id`.
   - Advance `last_acked_delivery_id = latest_delivery_id` and reset `unacked_count = 0` atomically before releasing `ack_mu_`.
3. Trigger `FlushAckLocked()` when **any** of:
   - `unacked_count >= std::max(1u, options_.max_inflight / 2)` on the read loop,
   - the `max_ack_delay_ms` timer fires with `latest_delivery_id > last_acked_delivery_id`, or
   - immediately prior to enqueueing a `ResyncRequest` or stopping/disconnecting the session.

---

## Evaluation plan and independent falsification criteria

1. **Experiment A — Conflation Correctness & Payload Reduction**:
   - **Correctness**: Run deterministic unit tests combining contiguous incrementals, `DELTA_OP_CLEAR` transitions, and injected gaps (`--drop_every_n > 0` and simulated `gap_since_tail`): assert exact level-by-level equality against an independent non-conflated `OrderBook` and assert **snapshot fallback** (no silent gap bridging) whenever `102` is dropped between `101` and `103`.
   - **Benchmark (`tools/recovery_study.py`, 1:1 ACKs held constant)**: Sweep `levels_per_side` $\in \{40, 250, 1000\}$ and `max_inflight` $\in \{1, 4, 16\}$ with 5 ms slow-reader delay. Conflation is accepted only if it reduces `snapshot_bytes` by $>80\%$ at $L \ge 250, \text{max\_inflight}=4$ without regressing slow-reader `book_age_ns` or introducing `errors`.
2. **Experiment B — Batched ACK Overhead Reduction & Monotonicity**:
   - **Benchmark (`tools/recovery_study.py`, snapshot reset held constant)**: Sweep `max_inflight` $\in \{4, 16, 32\}$ and `max_ack_delay_ms` $\in \{1, 5, 20\}$ under continuous load and idle burst pauses. ACK batching must yield zero `INVALID_RECEIPT` errors under concurrent timer+threshold+resync flushes while lowering `loopback_tx_bytes` and `cpu_ms` vs. 1:1 ACKs at `max_inflight >= 4`.
3. **Combined Evaluation**: Only combine Experiment A and Experiment B after both pass independently.
