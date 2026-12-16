# Proposal 002: Intended-Schedule Latency Measurement and Controlled Burst Workloads

## Problem statement

Two distinct measurement and workload limitations remain in the live simulation loop (`server/market_data_service.cpp:240-307`, `server/simulator.cpp:190`, and `client/client_session.cpp:459-470`):

1. **Incomplete latency stage separation (Coordinated Omission + missing callback timing)**:
   - `RunInstrumentLoop` schedules updates against a `steady_clock` deadline `next += period`, then calls `Simulator::GenerateIncremental`, which assigns `server_timestamp_ns = common::NowNs()` (`system_clock`, `common/logging.cpp:92-96`) *after* `sleep_until` wakeup jitter and *after* acquiring `publish_mu` (contended by `HandleSubscribe`, `HandleUnsubscribe`, and `HandleResync` on lines `159`, `191`, and `214`). Any delay between intended schedule time and lock acquisition is omitted from existing metrics.
   - On the client side (`client/client_session.cpp:460-470`), `callbacks_.on_incremental_latency_ns` (and similarly `on_snapshot_latency_ns`) fires **after** `apply_engine_.OnIncremental` (`applied_ns`) and **before** `on_incremental_msg` / `on_incremental` user callbacks. Existing latency telemetry therefore conflates upstream generator omissions and omits synchronous user callback execution time.
2. **Metronome-only arrival traffic (`server/market_data_service.cpp:241-244`)**: `RunInstrumentLoop` fires at constant `1e9 / updates_per_sec` intervals, never exercising short arrival microbursts at matched average offered load.

This proposal isolates intended-schedule latency decomposition and matched-load controlled bursts while explicitly deferring Hawkes processes and queue-reactive order flow until simpler experiments establish a need.

## Research context

- **Gil Tene (*How NOT to Measure Latency*) & Tyler Treat ([Benchmarking Message Queue Latency](https://bravenewgeek.com/benchmarking-message-queue-latency/))**: Timestamping an item only after a contendable generator acquires locks omits upstream scheduling and blocking delays (**Coordinated Omission**). Separating scheduled, generation, book-application, and post-callback timestamps exposes both upstream stalls and downstream queueing propagation without conflating stages.
- **Deferred literature (for future controlled study only)**: Self-exciting point processes (**Bacry, Mastromatteo, & Muzy, [arXiv:1502.04592](https://arxiv.org/abs/1502.04592)**), power-law limit-order placement (**Cont, Stoikov, & Talreja, *Operations Research* 2010**), and queue-reactive flow (**Huang, Lehalle, & Rosenbaum, [arXiv:1312.0563](https://arxiv.org/abs/1312.0563)**).

## Proposed design

### 1. Four-stage latency decomposition (`intended` -> `server` -> `applied` -> `post_callback`)

Add an optional field `uint64 intended_timestamp_ns = 6;` to `Incremental` in `proto/mdd.proto`, and record a dedicated post-callback timestamp in `ClientSession`:

- **Server timestamps (`RunInstrumentLoop` + `Simulator`)**:
  - At loop start, capture `start_steady = Clock::now()` alongside `start_wall_ns = common::NowNs()`. Compute `intended_timestamp_ns = start_wall_ns + duration_ns(next - start_steady)` before sleeping or locking `publish_mu`.
  - `Simulator::GenerateIncremental` continues setting `server_timestamp_ns = common::NowNs()` under `publish_mu` immediately after book mutation.
- **Client timestamps (`ClientSession::HandleServerMessage`)**:
  - Capture `applied_ns = common::NowNs()` after `ApplyEngine::OnIncremental` / `OnSnapshot` commits state (preserving backwards compatibility with existing `on_incremental_latency_ns`), then capture `post_callback_ns = common::NowNs()` **after** `callbacks_.on_incremental_msg`, `callbacks_.on_incremental`, and `callbacks_.on_snapshot` return.
- **Reported latency components (`mdd_loadtest` / callbacks)**:
  1. **Generator scheduling delay**: `server_timestamp_ns - intended_timestamp_ns` (OS wakeup jitter + `publish_mu` contention + loop catch-up backlog)
  2. **Delivery & book-apply latency**: `applied_ns - server_timestamp_ns` (server queue + gRPC transport + protobuf decode + `ApplyEngine`)
  3. **User callback execution latency**: `post_callback_ns - applied_ns` (measured cleanly via a dedicated `on_callback_latency_ns` or stage struct, separate from transport delivery)
  4. **End-to-end client-completed latency**: `post_callback_ns - intended_timestamp_ns` (and pre-callback `applied_ns - intended_timestamp_ns`)

*(Note: Backward wall-clock jumps are guarded via monotonic/non-negative checks and counted explicitly rather than underflowing `uint64_t`.)*

### 2. Matched-load, independently-seeded controlled burst workloads

Instead of implementing Hawkes thinning immediately, test queue absorption and tail latency using a deterministic **piecewise-constant microburst schedule** constrained to preserve exact mean offered load across configurations:

- **Matched mean offered rate $\bar{R}$**: Parameterize an instrument with `(updates_per_sec = R_bar, burst_multiplier = m >= 1.0, burst_duty = d in (0, 1), burst_period_ms)` where the loop cycles between:
  - an active burst window of duration $D_{\text{burst}} = d \cdot T_{\text{cycle}}$ at rate $R_{\text{burst}} = m \cdot \bar{R}$, and
  - a quiet baseline window of duration $T_{\text{cycle}} - D_{\text{burst}}$ at calibrated baseline rate
    $$R_{\text{base}} = \bar{R} \cdot \frac{1 - m \cdot d}{1 - d}$$
    valid whenever $m \cdot d \le 1$ (validated in `ValidateConfig`; e.g., for $\bar{R} = 1{,}000/\text{s}$, $d = 0.1$, $m = 5$: bursts emit at $5{,}000/\text{s}$ for 10% of each period and baseline emits at $\approx 555.6/\text{s}$ for the remaining 90%, holding long-run average rate fixed at `1,000 updates/s`!).
- Setting `burst_multiplier = 1.0` recovers exact existing fixed-period pacing (`next += period`).
- If randomized inter-arrival jitter (such as Markov-modulated Poisson) is added later, arrival pacing uses its own dedicated `schedule_rng_` independent of `InstrumentState::rng`, ensuring schedule timing never alters the generated book mutation stream at a given `seed`.

## Explicitly deferred scope (and rationale)

| Deferred feature | Reason for deferral |
| --- | --- |
| Hawkes exponential thinning scheduler | Even with an $O(1)$ recursive intensity formula per candidate draw, Ogata's thinning takes random rejection steps per accepted event (only bounded via fallback caps, not worst-case constant work), and prior branching-ratio bounds (`0.90` vs `0.95`) were uncalibrated to any empirical feed trace. |
| Power-law level placement ($\alpha = 1.7$) | Choosing a spatial exponent without empirical venue calibration injects arbitrary microstructure assumptions into dissemination benchmarking. |
| Queue-reactive multi-delta sweeps | Conditioning order flow on book depth couples state generation to arrival timing before deterministic matched-load microbursts isolate queueing and recovery effects. |

## Failure modes and edge cases

| Edge case | Mitigation |
| --- | --- |
| Invalid burst parameters (`m * d > 1`, `d <= 0`, `d >= 1`, `burst_multiplier < 1`) | Rejected cleanly in `ValidateConfig` (`R_base` would be negative or offered rate would exceed $\bar{R}$). |
| Burst backlog falls behind wall time | Compute exact step debt from scheduled timestamps so `generator_scheduling_delay` reflects catch-up lag cleanly. |
| Legacy server without `intended_timestamp_ns` (`0`) | Client omits `generator_scheduling_delay` / `end_to_end` stats cleanly instead of subtracting `0`. |
| Clock step shifts `common::NowNs()` backward | Count backward deltas as `clock_backward_anomalies` and avoid wrapping unsigned latencies. |

## Evaluation plan (neutral measurement)

1. **Schedule decomposition + lock-stall propagation (`mdd_loadtest`)**:
   - Run matched `1,000 updates/s` periodic traffic while injecting periodic `Subscribe`/`ResyncRequest` storms that hold `publish_mu` (e.g., 5–10 ms stalls) alongside controlled callback work (e.g., 0 ms vs 2 ms user callback).
   - Measure **neutrally** how generator lock contention increases `generator_scheduling_delay` (`server_timestamp_ns - intended_timestamp_ns`) AND whether catch-up bursts after lock release also elevate downstream `delivery_apply_latency` (`applied_ns - server_timestamp_ns`), while confirming `callback_latency` (`post_callback_ns - applied_ns`) isolates user-handler slowdowns from transport delivery.
2. **Matched offered-load verification & burst shape sweep**:
   - Across `burst_multiplier` $\in \{1, 3, 5, 8\}$ at fixed `updates_per_sec = 1,000` and fixed `duty = 0.1` ($T_{\text{cycle}} = 200\text{ ms}$), verify **first** that total generated messages over 30s stay within $\pm 1\%$ of `30,000` across all multipliers (confirming average offered load is held constant) and that generated book sequences match at identical `seed`.
   - Measure tail distributions (`p50`/`p99`/`p999`), `backpressure_drops`, `superseded`, `snapshot_bytes`, and `book_age_ns` neutrally across `queue` $\in \{4, 16, 64, 256\}$ to isolate burstiness from traffic volume.
