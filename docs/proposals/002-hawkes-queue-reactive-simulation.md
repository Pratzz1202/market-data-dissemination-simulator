# Proposal 002: Hawkes Microburst Pacing, Queue-Reactive Order Flow, and Coordinated-Omission Timestamps

## Problem statement

The live simulation loop has three blind spots that conceal realistic feed-handler failure modes:

1. **Constant-rate periodic arrivals (`server/market_data_service.cpp:241-263`)**: `RunInstrumentLoop` schedules updates at a fixed interval `next += period` (e.g., 1.000 ms for `1,000 updates/s`). At steady state, a fast client with `queue_limit_per_instrument = 4` never observes transient microburst overflows, even though real exchange traffic clusters orders-of-magnitude above mean rate during sweeps, quote updates, and macro releases.
2. **Spatially uniform book mutations (`server/simulator.cpp:141-165`)**: Removals sample uniformly across all price levels (`PickPriceFromMap`), upserts sample uniformly across `[1, levels_per_side]`, every incremental contains exactly one `LevelDelta`, and order sizes are independent of inside spread or queue depth. There are no aggressive market-order sweeps that clear multiple price levels atomically, even though `proto/mdd.proto` already supports `repeated LevelDelta updates = 4;`.
3. **Post-lock Coordinated Omission on timestamps (`server/simulator.cpp:190`, `server/market_data_service.cpp:256-263`)**: `Simulator::GenerateIncremental` stamps `server_timestamp_ns = common::NowNs()` *after* `sleep_until` wakeup jitter and *after* acquiring `publish_mu`. Under thread contention or `HandleSubscribe` stalls, the delay between a scheduled event deadline and actual generation is excluded from `incremental_latency_ns` and `book_age_ns`.

## Research foundation

- **Cont, Stoikov, & Talreja (*Operations Research*, 2010, *A Stochastic Model for Order Book Dynamics*)**: Limit order arrival intensity decays as a power law in tick distance $i$ from the opposite best quote, $\lambda(i) = k i^{-\alpha}$ with empirical $\alpha \in [1.5, 2.0]$, concentrating liquidity formation and churn near the top of book rather than uniformly across 30–40 levels.
- **Huang, Lehalle, & Rosenbaum ([arXiv:1312.0563](https://arxiv.org/abs/1312.0563), *JASA* 2015, *Simulating and analyzing order book data: The queue-reactive model*)**: Arrival, cancellation, and market-order intensities depend explicitly on current queue depth at the inside levels and reference price state; deeper top-of-book queues dampen aggressive consumption and attract cancellations.
- **Bacry, Mastromatteo, & Muzy ([arXiv:1502.04592](https://arxiv.org/abs/1502.04592), *Hawkes processes in finance*)**: High-frequency order flows exhibit self- and mutually-exciting temporal clustering modeled by a point process with intensity $\lambda(t) = \mu + \sum_{t_i < t} \alpha e^{-\beta (t - t_i)}$. With an exponential kernel, the branching ratio $n = \alpha / \beta < 1$ guarantees stationarity with mean rate $\mathbb{E}[\lambda] = \mu / (1 - n)$ and supports exact $O(1)$ recursive state updates via Ogata's thinning algorithm.
- **Gil Tene (*How NOT to Measure Latency*) & Tyler Treat ([Benchmarking Message Queue Latency](https://bravenewgeek.com/benchmarking-message-queue-latency/))**: Measuring latency from when a blocked/contended generator finally executes rather than from its intended schedule time hides tail stalls (**Coordinated Omission**).

## Proposed design

### 1. Deterministic $O(1)$ Hawkes arrival scheduler (`Simulator` + `RunInstrumentLoop`)

Add optional arrival configuration to `InstrumentDefinition` in `proto/mdd.proto`:

```protobuf
enum ArrivalModel {
  ARRIVAL_PERIODIC = 0;     // preserves existing fixed-period pacing
  ARRIVAL_HAWKES = 1;       // self-exciting bursts at matched long-run updates_per_sec
}
```

- Parameterize by `(updates_per_sec, branching_ratio n in [0, 0.9), decay_hz beta)` with baseline rate $\mu = \text{updates\_per\_sec} \cdot (1 - n)$ and jump $\alpha = n \cdot \beta$.
- Maintain `(double intensity, uint64_t virtual_ns)` inside `Simulator::InstrumentState` (drawn strictly from `state->rng`), computing the next inter-arrival interval $\Delta t$ via Ogata's thinning in $O(1)$ per event:
  - Decaying intensity $\lambda(t + s) = \mu + (\lambda(t) - \mu) e^{-\beta s}$.
  - Candidate step $s \sim \text{Exp}(\lambda_{\max})$, accept with probability $\lambda(t + s) / \lambda_{\max}$; on accept, update $\lambda \leftarrow \lambda(t + s) + \alpha$.
- `RunInstrumentLoop` sleeps until `start_time + offset_ns` where `offset_ns` advances by the deterministic $\Delta t$ schedule. Because randomness comes solely from `state->rng`, two runs with the same seed share the exact same arrival schedule and message stream while testing real burst absorption.

### 2. Distance-weighted and queue-reactive multi-delta sweeps

Add an optional `OrderFlowModel` (`FLOW_UNIFORM = 0`, `FLOW_QUEUE_REACTIVE = 1`):

- **Power-law placement**: Sample tick distance $i \in [1, L]$ proportional to $i^{-\alpha}$ (default $\alpha = 1.7$, precomputed static CDF table per `InstrumentState` at construction so hot-path sampling is $O(\log L)$ or $O(1)$ via alias table with zero allocations).
- **Queue-reactive market-order sweeps**: With probability weighted by top-of-book imbalance / thin opposite depth, emit a single atomic `Incremental` containing multiple `LevelDelta` updates (`DELTA_OP_REMOVE` on consumed levels + optional `DELTA_OP_UPSERT` residual size on the partially filled level).
- **Invariant preserved**: `OrderBook::ApplyBatch` and client `OrderBookView::ApplyIncremental` already validate and apply multi-delta `Incremental` messages atomically under `publish_mu_`, so replay determinism and `TestClientBookMatchesServerBook` remain intact.

### 3. Intended-schedule timestamps to eliminate generator Coordinated Omission

Add `uint64 intended_timestamp_ns = 6;` to `mdd.proto`'s `Incremental` (optional, backward compatible):

- `RunInstrumentLoop` passes the wall-clock equivalent of its scheduled deadline (`intended_ns`) into `GenerateIncremental`, while `server_timestamp_ns` continues recording actual generation time after `publish_mu_`.
- `mdd_loadtest` reports both:
  - Transport + client latency (`applied_ns - server_timestamp_ns`), and
  - End-to-end service latency (`applied_ns - intended_timestamp_ns`), exposing server lock stalls and pacing lag under CPU saturation.

## Failure modes and edge cases

| Edge case | Mitigation |
| --- | --- |
| Hawkes branching ratio $n \ge 1$ | `ValidateConfig` rejects `hawkes_branching_ratio < 0.0` or `>= 0.95` (non-stationary blow-up). |
| Thinning loop unbounded iterations | Cap per-step rejection draws or bound $\alpha / \beta$; for $n < 0.95$ expected acceptance per candidate is bounded. |
| Sweep empties an entire side of the book | Clamp sweep depth to leave at least 1 level when `!allow_crossed_books`, or replenish inside spread on next tick. |
| Bursts saturate `sleep_until` pacing | `intended_timestamp_ns` records exact backlog lag rather than concealing burst stalls. |

## Evaluation plan

1. **Same-mean burst stress test**: Run `fanout_1x100_1k.json` at `1,000 updates/s` long-run mean comparing `ARRIVAL_PERIODIC` vs `ARRIVAL_HAWKES` ($n = 0.7$, $\beta = 200\text{ s}^{-1}$) with 4 fast readers and `queue_limit_per_instrument` $\in \{4, 16, 64, 256\}$.
2. **Falsification criteria**:
   - Observed empirical mean rate under `ARRIVAL_HAWKES` stays within $\pm 5\%$ of `1,000/s` over 30s while inter-arrival variance exceeds Poisson (`CV > 1.5`).
   - `queue=4` exhibits nonzero burst overflows on fast readers under `ARRIVAL_HAWKES` whereas `ARRIVAL_PERIODIC` stays at `0`, demonstrating sensitivity to queue sizing hidden by metronome traffic.
   - Multi-delta sweep increments pass `mdd_replay --strict` and byte-identical client-vs-server verification over 10,000 updates.
