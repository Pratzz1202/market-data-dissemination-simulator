# Proposal 002: Intended-Schedule Latency Measurement and Controlled Burst Workloads

## Problem statement

Two distinct measurement and workload limitations remain in the simulation loop (`server/market_data_service.cpp:240-307` and `server/simulator.cpp:190`):

1. **Coordinated Omission in generation timestamps (`server/simulator.cpp:190`, `server/market_data_service.cpp:251-263`)**: `RunInstrumentLoop` paces updates against a `steady_clock` deadline `next += period`, then calls `Simulator::GenerateIncremental`, which assigns `server_timestamp_ns = common::NowNs()` (`system_clock`, `common/logging.cpp:92-96`) *after* `sleep_until` wakeup jitter and *after* acquiring `publish_mu` (contended by `HandleSubscribe`, `HandleUnsubscribe`, and `HandleResync` on lines `159`, `191`, and `214`). Any delay between scheduled generation time and lock acquisition is hidden from client latency metrics.
2. **Metronome-only arrival traffic (`server/market_data_service.cpp:241-244`)**: `RunInstrumentLoop` fires at constant `1e9 / updates_per_sec` intervals. At steady rate, small per-instrument queues never experience short arrival bursts unless a separate burst schedule is tested.

Prior drafts of this proposal bundled intended-schedule timestamps with self-exciting Hawkes arrivals and queue-reactive power-law order flow. That coupling mixed unrelated hypotheses, introduced uncalibrated microstructure parameters, reused one RNG across arrivals and book state, and risked unbounded per-event rejection work. This revision separates out the two concrete prerequisites—latency decomposition and controlled burst pacing—and explicitly defers Hawkes and queue-reactive simulation until simpler experiments establish a need.

## Research context

- **Gil Tene (*How NOT to Measure Latency*) & Tyler Treat ([Benchmarking Message Queue Latency](https://bravenewgeek.com/benchmarking-message-queue-latency/))**: Timestamping an item only after a contendable generator acquires locks omits upstream scheduling and blocking delays (**Coordinated Omission**). Recording the *intended* deadline separately from the *actual* emission timestamp exposes upstream generator stalls without corrupting transport timing.
- **Deferred literature (for future controlled study only)**: Self-exciting point processes (**Bacry, Mastromatteo, & Muzy, [arXiv:1502.04592](https://arxiv.org/abs/1502.04592)**), power-law limit-order placement (**Cont, Stoikov, & Talreja, *Operations Research* 2010**), and queue-reactive flow (**Huang, Lehalle, & Rosenbaum, [arXiv:1312.0563](https://arxiv.org/abs/1312.0563)**).

## Proposed design

### 1. Intended-schedule timestamp separation

Add an optional field `uint64 intended_timestamp_ns = 6;` to `Incremental` in `proto/mdd.proto`:

- At loop entry in `RunInstrumentLoop`, capture `start_steady = Clock::now()` alongside `start_wall_ns = common::NowNs()`. Before sleeping or taking `publish_mu`, compute the event's scheduled emission time `intended_ns = start_wall_ns + duration_ns(next - start_steady)` (holding a single loop-relative wall epoch, avoiding direct steady-vs-wall subtraction).
- `Simulator::GenerateIncremental` continues setting `server_timestamp_ns = common::NowNs()` under `publish_mu` right after generating the update.
- `ClientSession` / `mdd_loadtest` reports three distinct distributions cleanly:
  - **Generator scheduling delay**: `server_timestamp_ns - intended_timestamp_ns` (measures OS wakeup jitter + `publish_mu` contention + loop backlog)
  - **Delivery and processing latency**: `applied_ns - server_timestamp_ns` (measures queueing, gRPC serialization/transport, and client callback time)
  - **End-to-end latency**: `applied_ns - intended_timestamp_ns`

*(Note: Because `server_timestamp_ns` and `intended_timestamp_ns` both derive from wall time across one host process during loopback tests, wall-clock NTP steps are detectable when `server_timestamp_ns < intended_timestamp_ns` or can be avoided on single-host tests via an optional monotonic baseline; cross-host skew remains out of scope for same-host benchmarking.)*

### 2. Independently-seeded controlled burst workloads

Instead of immediately implementing stochastic Hawkes thinning, test queue absorption and tail latency using a deterministic **piecewise-constant microburst schedule** driven completely independently of book state:

- Configure optional periodic bursts in `InstrumentConfig`: `(updates_per_sec, burst_multiplier, burst_duration_ms, burst_period_ms)` — with `burst_multiplier = 1` preserving exact periodic behavior.
- If randomized inter-arrival jitter is enabled (e.g., Poisson or two-state Markov-modulated Poisson arrivals matching target mean rate), give arrival pacing its own dedicated RNG (`schedule_rng_`) separate from `InstrumentState::rng`, so changing arrival timing **never alters** the sequence of simulated book price/size mutations for a given `seed`.
- Compare queue behavior neutrally across `queue_limit_per_instrument` $\in \{4, 16, 64, 256\}$ and `max_inflight` $\in \{0, 1, 4, 16\}$ without requiring overflows as an experiment pass condition.

## Explicitly deferred scope (and rationale)

| Deferred feature | Reason for deferral |
| --- | --- |
| Hawkes exponential thinning scheduler | Even with an $O(1)$ recursive intensity formula per candidate draw, Ogata's thinning uses random rejection steps so work per *accepted* event is bounded only up to a fallback cap rather than strictly constant; in addition, prior drafts specified inconsistent branching-ratio caps (`0.90` vs `0.95`) without calibrating burstiness to a real workload. |
| Power-law level placement ($\alpha = 1.7$) | Choosing an exponent without empirical calibration against target exchange order-book data injects arbitrary microstructure assumptions into dissemination benchmarks. |
| Queue-reactive multi-delta sweeps | Conditioning order flow on simulated book depth couples book state changes to arrival timing before simple deterministic microbursts isolate transport and queueing effects. |

Revisit Hawkes or queue-reactive traffic only if deterministic microburst schedules fail to differentiate feed-handler policies or once empirical venue trace calibration is added.

## Failure modes and edge cases

| Edge case | Mitigation |
| --- | --- |
| Burst backlog falls far behind wall time | Catch-up bound on `next`: cap accumulated ticks behind `now` or report rising `generator_scheduling_delay` explicitly while preserving catch-up observability. |
| Legacy server without `intended_timestamp_ns` (`0`) | `mdd_loadtest` omits `generator_scheduling_delay` / `end_to_end` stats cleanly when `intended_timestamp_ns == 0` instead of subtracting `0`. |
| Clock step shifts `common::NowNs()` backward | Clamp subtraction to signed/non-negative checks and count negative deltas as `clock_backward_anomalies` rather than unsigned underflow (`uint64_t` wraparound). |

## Evaluation plan

1. **Schedule decomposition experiment (`mdd_loadtest` + injected lock stall)**:
   - Run `1,000 updates/s` periodic traffic while injecting periodic `Subscribe`/`ResyncRequest` storms that hold `publish_mu` (e.g., 5–10 ms bursts).
   - Verify **delivery & processing latency** (`applied_ns - server_timestamp_ns`) remains unchanged while **generator scheduling delay** (`server_timestamp_ns - intended_timestamp_ns`) directly surfaces the lock stalls previously hidden by Coordinated Omission.
2. **RNG independence & neutral burst sweep**:
   - Verify identical book state sequences (`seq`, `Side`, `price`, `size`) across periodic vs bursty schedules at the same `seed`.
   - Measure `p50`/`p99`/`p999` across the three latency components, `backpressure_drops`, `superseded`, and `book_age_ns` across `queue` $\in \{4, 16, 64, 256\}$ under `burst_multiplier` $\in \{1, 4, 10\}$ with zero premature assumptions about which queue size must overflow.
