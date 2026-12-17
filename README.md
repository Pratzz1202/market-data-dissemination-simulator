# Market data dissemination simulator

[![CI](https://github.com/Pratzz1202/market-data-dissemination-simulator/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Pratzz1202/market-data-dissemination-simulator/actions/workflows/ci.yml)

A C++20 testbed for measuring how a slow subscriber recovers a price-level
order book. A publisher sends snapshots and sequenced updates over gRPC.
Each reader rebuilds its own book. The load tester measures how old that
book is, which updates reached every reader, and how much CPU and traffic
recovery consumed.

[Design](docs/design.md) · [Protocol](docs/protocol.md) · [Run experiments](docs/experiments.md) · [Linux results](docs/linux-recovery/README.md)

## What happens when a reader falls behind?

On queue overflow, **reset** discards pending messages for the instrument
and sends a fresh snapshot. **Conflation** merges consecutive updates into
the last unsent message when possible. Earlier messages keep their place.

In [144 Linux trials](docs/linux-recovery/trials.csv), conflation reduced
traffic in **all 72 paired comparisons**. It left the slow reader with an
older book in **60 of 72**. The other 12 pairs used a single queue slot and
the same extra processing delay for snapshots and incrementals.

| Queue slots | Outstanding limit | Change in book age | Change in traffic |
| ---: | ---: | ---: | ---: |
| 1 | 1 | −0.14 ms | −45.1% |
| 4 | 4 | +12.67 ms | −28.1% |

These are median paired changes from reset to conflation on plain TCP
loopback. One of four readers took an extra 5 ms per frame. Each row covers
three seeds. With one slot and one outstanding delivery, **neither policy
delivered a single individual transition to all four readers** during the
measurement windows. A recent book can still omit most of its history.

The [full comparison](docs/linux-recovery/README.md) varies queue capacity,
outstanding deliveries and snapshot cost independently. It also includes
Linux netem delay, jitter and packet loss. The workload uses synthetic
depth on one host. The simulator generates price levels
without matching individual orders.

## Build and reproduce

Use CMake 3.20+, a C++20 compiler, gRPC, Protobuf and Python 3. Python runs
the CLI tests and experiment scripts.

- macOS with Homebrew — `brew install cmake grpc protobuf`
- Ubuntu 24.04 — `sudo apt install build-essential cmake pkg-config python3 protobuf-compiler protobuf-compiler-grpc libprotobuf-dev libgrpc++-dev`

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j 4
ctest --test-dir build --output-on-failure
```

For a five-second comparison, run the command below with the default reset
policy, then repeat it with `--conflate` appended.

```sh
./build/mdd_loadtest --inprocess_config docs/bench_configs/burst_checked.json \
  --clients 4 --duration_sec 5 --measure_fanout --slow_clients 1 \
  --incremental_processing_delay_ms 5 --snapshot_processing_delay_ms 5 \
  --queue_limit_per_instrument 1 --max_inflight 1 --loopback
```

Compare the mean in `book_age_ns client=0`, the `complete` count in
`fanout`, and the byte counts in `resources`.
Remove `--loopback` for in-process gRPC. The [experiment guide](docs/experiments.md)
covers the 30-second trials, timing definitions and validation checks.

## Record and replay

Start the server in one terminal and the client in another. The example
uses an unauthenticated local connection.

```sh
./build/mdd_server --config docs/bench_configs/burst_checked.json --seed 123 \
  --address 127.0.0.1:50051 --health_port 8081 --record_path build/feed.record
```

```sh
./build/mdd_client --host 127.0.0.1:50051 --subscribe BTC-USD --depth 10
```

Stop the server with Ctrl-C to write the recording footer, then run
`./build/mdd_replay --record_path build/feed.record --strict`. Replay
checks file integrity, sequence continuity and recorded book checksums.
The recording captures source events before any simulated delivery loss.

The server exposes `/healthz`, `/readyz` and `/metrics` on port 8081 in
this example. See [stream recovery](docs/design.md) for how watermarks
expose a missing final update and why a subscription needs its own generation.

[Contributing](CONTRIBUTING.md) · [MIT license](LICENSE)
