# Proposal 001: Price-Level Delta Conflation and Batched Acknowledgements (Split Experiments)

## Problem statement

In the 64-trial TCP loopback study ([`docs/tcp-windows.csv`](../tcp-windows.csv), [`docs/resources.md`](../resources.md)), capping `max_inflight` at `1` or `4` with a 4-slot per-instrument queue (`slow_4`, 8 runs per configuration over a `3000.06 ms` median window) cut the delayed reader's mean book age from `2,004.70 ms` (`max_inflight=0`) to `3.23 ms` (`max_inflight=1`) and `12.90 ms` (`max_inflight=4`), but introduced two distinct overheads:

1. **Full-book snapshot replacement on every overflow (`server/publisher.cpp:271-278`)**: When `ClientConnection::Enqueue` rejects an incremental (`queue.size() >= per_instrument_queue_limit_`), `Publisher::PublishIncremental` builds a full `Snapshot` via `Simulator::BuildSnapshot` and replaces the queue via `EnqueueReset`. On the 80-level synthetic book, median `payload_bytes` rose from `170.6 kB/s` (`511,816 B` over `3.00 s` at `max_inflight=0`) to `247.5 kB/s` (`742,612 B` over `3.00 s` at `max_inflight=1`), with `snapshot_bytes` (`308,778 B` median over `3.00 s`, or `102.9 kB/s`) accounting for `41.58%` of total serialized payload (`40.38%` at `max_inflight=4`; `40.02%` at `max_inflight=16`). Copying and serializing the full book scales linearly in total depth ($O(L)$) rather than in touched price levels ($O(K_{\text{touched}})$).
2. **Per-message reverse-path acknowledgements (`client/client_session.cpp:280-294`)**: `ClientSession::Run()` enqueues a `ClientMsg.consumed_through` frame for **every** incoming snapshot, incremental, or watermark. Over the 3-second run with 4 subscribers (`~3,167–3,198` delivered data frames/s across the four clients combined), per-frame ACKs plus framing overhead helped push total `loopback_tx_bytes` from `551.3 kB/s` (`max_inflight=0`) to `1,105.7 kB/s` (`max_inflight=1`) and `cpu_ms / wall_ms` from `21.51%` to `42.95%`.

Because server-side payload bloat (full-book snapshots) and client-side control traffic (`consumed_through` frequency) are independent mechanisms, this proposal **splits them into two separate experiments (Experiment A and Experiment B)** evaluated independently before testing them together.

## Research foundation and constraints

- **Costa, Codreanu, & Ephremides ([arXiv:1506.08637](https://arxiv.org/abs/1506.08637), *On the Age of Information in Status Update Systems with Packet Management*)** and **Yates et al. ([arXiv:2007.08564](https://arxiv.org/abs/2007.08564))**: Waiting-packet replacement reduces AoI when updates are self-contained (idempotent) and replacement messages have bounded service cost. Incrementals fail both premises if unguarded: they form a causal `prev_seq -> seq` chain (so skipping an unmerged sequence silently corrupts state), and replacing them with a full snapshot expands message size with book depth $L$.
- **CME Group MDP 3.0 Conflated TCP**: Production conflated feeds batch per-level changes over congestion windows only across strictly contiguous updates, falling back to snapshot recovery whenever continuity is uncertain.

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
   - The tail entry in `queues_[instrument_id]` must be an unsent `Incremental`, AND no sequence was dropped/skipped since that tail was enqueued (track a `bool gap_since_tail` per instrument in `ClientConnection`, set whenever an incremental is suppressed or rejected without queue replacement).
   - Incoming incremental `B` may merge into queued tail `A` **if and only if** `!gap_since_tail && B.prev_seq() == A.seq() && B.seq() > A.seq()` (with `A` itself constructed from strictly contiguous incrementals, and each arriving unmerged `B` satisfying `B.seq() - B.prev_seq() == 1`).
2. **Identical `instrument_id` and subscription `generation`**:
   - Coalescing occurs strictly within `queues_[instrument_id]` and only when `tail_msg.generation() == incoming_msg.generation()`. Any `generation` change clears/replaces the queue rather than merging across generations.
3. **Snapshot fallback whenever continuity cannot be established**:
   - If `!gap_since_tail` is violated, `queues_[instrument_id]` is empty/starts only with a `Snapshot` (and `queue_limit == 1`), `B.prev_seq() != A.seq()`, or unique conflated deltas exceed $\alpha \cdot L_{\text{book}}$ (e.g., $\alpha = 0.5$), `Publisher` falls back to `EnqueueReset(Snapshot)` unchanged.
   - Any client that does not advertise `"delta_conflation"` in `ClientHello.capabilities` keeps the legacy `seq - last_seq == 1` check in `common::Follows` (`common/feed_validation.h:9-12`) and uses `EnqueueReset(Snapshot)`.
4. **Causal ordering preservation for `DELTA_OP_CLEAR`**:
   - Maintain per-side state (`bool has_clear[2]` and `std::map<int64_t, mdd::LevelDelta> post_clear[2]` for Bid/Ask).
   - When a delta has `DELTA_OP_CLEAR` for a side: clear `post_clear[side]` and set `has_clear[side] = true`.
   - When emitting the merged `updates` list for each side: if `has_clear[side]`, emit the `DELTA_OP_CLEAR` entry **before** every entry in `post_clear[side]`; never allow a pre-`CLEAR` `UPSERT` or `REMOVE` to survive `CLEAR`, and never sort/merge `CLEAR` out of causal order after subsequent `UPSERT`/`REMOVE`s.
5. **Independent verification against an authoritative non-conflated book**:
   - Validate merged `updates` atomically with `common::ValidUpdates` before mutation.
   - Verify all unit and fault-injection tests against an independent `server::OrderBook` oracle that applies raw unmerged sequence `[1..N]` deltas and drops zero intermediate updates.

---

## Experiment B: Timer-Bounded Batched Consumer Acknowledgements (`ClientSession`)

### Why read-idle-only flushing is insufficient

`ClientSession::Run()` (`client/client_session.cpp`) currently consumes `grpc::ClientReaderWriter::Read(&incoming)` synchronously. `Read()` blocks until a frame arrives or the stream closes; it does **not** return a non-blocking "nothing buffered" status while healthy. Relying solely on "flush before blocking when idle" would leave up to `max_inflight / 2 - 1` credits un-acknowledged whenever upstream pauses at a burst boundary, starving small inflight windows (`max_inflight = 1` or `4`) for an arbitrary pause duration.

### Proposed ACK batching design

Run Experiment B independently from Experiment A (keeping existing snapshot resets enabled):

1. Track `unacked_count`, `last_delivery_id`, and `last_ack_sent_time` under mutex protection shared with a periodic flush condition/timer (e.g., `max_ack_delay_ms = 5 ms` when `max_inflight > 1`).
2. Emit `ClientMsg.consumed_through(last_delivery_id)` when **any** of:
   - `unacked_count >= std::max(1u, options_.max_inflight / 2)` (for `max_inflight = 1`, this remains 1:1 unless window sizing increases),
   - the `max_ack_delay_ms` flush timer expires with `unacked_count > 0`, or
   - immediately prior to sending a `ResyncRequest` or shutting down the session.
3. No server change is required: `ClientConnection::Acknowledge(through)` (`server/publisher.cpp:80-86`) already treats `through` as a monotonic high-water mark (`consumed_`).

---

## Evaluation plan and independent falsification criteria

1. **Experiment A — Conflation Correctness & Payload Reduction**:
   - **Correctness**: Run deterministic unit tests combining contiguous incrementals, `DELTA_OP_CLEAR` transitions, and injected gaps (`--drop_every_n > 0` and simulated `gap_since_tail`): assert exact level-by-level equality against an independent non-conflated `OrderBook` and assert **snapshot fallback** (no silent gap bridging) whenever `102` is dropped between `101` and `103`.
   - **Benchmark (`tools/recovery_study.py`, 1:1 ACKs held constant)**: Sweep `levels_per_side` $\in \{40, 250, 1000\}$ and `max_inflight` $\in \{1, 4, 16\}$ with 5 ms slow-reader delay. Conflation is accepted only if it reduces `snapshot_bytes` by $>80\%$ at $L \ge 250, \text{max\_inflight}=4$ without regressing slow-reader `book_age_ns` or introducing `errors`.
2. **Experiment B — Batched ACK Overhead Reduction**:
   - **Benchmark (`tools/recovery_study.py`, snapshot reset held constant)**: Sweep `max_inflight` $\in \{4, 16, 32\}$ and `max_ack_delay_ms` $\in \{1, 5, 20\}$ under both continuous load and idle burst gaps. ACK batching is accepted only if it lowers `loopback_tx_bytes` and server/client `cpu_ms` vs. 1:1 ACKs at `max_inflight >= 4` without stalling delivery across multi-second idle pauses.
3. **Combined Evaluation**: Only combine Experiment A and Experiment B after both pass independently.
