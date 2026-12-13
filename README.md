# Market data dissemination simulator

[![CI](https://github.com/Pratzz1202/market-data-dissemination-simulator/actions/workflows/ci.yml/badge.svg)](https://github.com/Pratzz1202/market-data-dissemination-simulator/actions/workflows/ci.yml)

A C++20 server publishes synthetic order book depth over bidirectional
gRPC. Each client rebuilds the book from a full snapshot and sequenced
changes. The simulator measures what clients actually apply when the
publisher skips updates or one reader falls behind.

## How stale is a slow client's book?

Four clients subscribed to one instrument at 1,000 updates per second.
One took an extra 5 ms to process each incremental. The table shows
medians from five runs per setting.

| Queue limit | Slow client's mean book age | Other clients' median age | Snapshots applied across all clients | Updates applied by all four |
| ---: | ---: | ---: | ---: | ---: |
| 256 | 138.93 ms | 0.59 ms | 10 | 13.85% |
| 4 | 8.29 ms | 0.60 ms | 436 | 14.66% |

Shortening the queue helped the slow reader see a fresher book. It still
missed most individual updates. **A snapshot restores state, but it
cannot tell you what happened between snapshots.**

[Experiment and raw results](docs/benchmarks.md) · [Recovery design](docs/design.md) ·
[Protocol and recording format](docs/protocol.md)

## Build and reproduce

Install CMake 3.20+, a C++20 compiler, gRPC and Protobuf. On macOS use
`brew install cmake grpc protobuf`. On Ubuntu install `build-essential
cmake protobuf-compiler protobuf-compiler-grpc libprotobuf-dev libgrpc++-dev`.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
./build/mdd_loadtest --inprocess_config docs/bench_configs/fanout_1x100_1k.json \
  --clients 4 --duration_sec 3 --measure_fanout --slow_clients 1 \
  --incremental_processing_delay_ms 5 --queue_limit_per_instrument 4
```

Change the queue limit to 256 for the comparison. Run
`python3 tools/recovery_study.py > build/trials.csv` for all 25 trials.

## What happens if the last update goes missing?

```sh
./build/mdd_loadtest --inprocess_config docs/bench_configs/fanout_1x100_1k.json \
  --clients 4 --duration_sec 3 --measure_fanout --drop_every_n 1
```

This suppresses every incremental before fan-out. Clients still receive
periodic sequence numbers and request snapshots when behind. Expect zero
delivered incrementals, nonzero resyncs and no incremental latency samples.
If a client queue fills, the publisher replaces pending data with a
current snapshot during the same publish call.

## Separate processes and replay

Start the server, then run the client in another terminal.

```sh
./build/mdd_server --config instruments.json --seed 123 \
  --address 127.0.0.1:50051 --health_port 8081 --record_path build/feed.record
```

```sh
./build/mdd_client --host localhost:50051 --subscribe BTC-USD --subscribe ETH-USD --depth 10
```

The health service exposes `/healthz`, `/readyz` and `/metrics`.
Stop the server with Ctrl-C to finalize its recording, then run
`./build/mdd_replay --record_path build/feed.record --strict`.
Strict replay requires a complete MDD2 file. It checks framing, checksum,
sequence continuity, snapshot consistency and final levels.

The source generates aggregate price levels. It does not match orders.
The experiments use in-process gRPC and application-level loss injection.
They establish no latency bound for a network or a live exchange.
The example uses insecure local transport.
