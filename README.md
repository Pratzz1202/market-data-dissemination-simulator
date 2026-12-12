# Market data dissemination simulator

[![CI](https://github.com/Pratzz1202/market-data-dissemination-simulator/actions/workflows/ci.yml/badge.svg)](https://github.com/Pratzz1202/market-data-dissemination-simulator/actions/workflows/ci.yml)

A C++20 server streams simulated order book depth over bidirectional gRPC.
Each client rebuilds the book from a snapshot and sequenced updates. You can
drop updates, slow a client down and replay the original feed to check recovery.

## Run a recovery test

Install CMake 3.20+, a C++20 compiler, gRPC and Protobuf.
On macOS use `brew install cmake grpc protobuf`. On Ubuntu install
`build-essential cmake protobuf-compiler protobuf-compiler-grpc libprotobuf-dev libgrpc++-dev`.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure

./build/mdd_loadtest --inprocess_config docs/bench_configs/fanout_1x100_1k.json \
  --clients 10 --duration_sec 3 --drop_every_n 50
```

The test starts one instrument at 1,000 updates per second and skips
every 50th update before publishing. One local run counted 600 missed
client deliveries, 600 resyncs served and zero client errors. A single
skipped update affects all ten clients. Counts can vary near the measurement
boundaries. Remove `--drop_every_n 50` to run the baseline.

## How recovery works

| Event | Behavior |
| --- | --- |
| Subscribe | The server sends every price level at sequence S. Display depth only affects the client view. |
| Next update | The client checks both sequence fields and validates every change before applying the batch. |
| Gap, duplicate or invalid update | The client requests a snapshot and ignores further updates for that instrument until recovery. |
| Slow consumer | A full queue drops the incoming update. The next publish replaces stale data for that client and instrument with a fresh snapshot. |
| Unsubscribe | The client clears local state. The server rejects resync requests without an active subscription. |

**Why full depth?** If the client receives only ten levels, deleting the best
bid reveals an eleventh price it never received. Sequence numbers can still
be correct while the book is wrong. The [integration tests](tests/test_integration.cpp)
compare every reconstructed level with the server after a stream of updates.

## Run separate processes

Start the server in one terminal and the client in another.

```sh
./build/mdd_server --config instruments.json --seed 123 \
  --address 127.0.0.1:50051 --health_port 8081 --record_path /tmp/mdd.record
```

```sh
./build/mdd_client --host localhost:50051 --subscribe BTC-USD --subscribe ETH-USD --depth 10
```

The health service exposes `/healthz`, `/readyz` and Prometheus counters
at `/metrics`. Stop the server with Ctrl-C before replaying.

```sh
./build/mdd_replay --record_path /tmp/mdd.record --strict
```

Recording happens before simulated delivery loss. Strict replay checks
per-instrument continuity, valid price levels and final book integrity.
Empty files and malformed or incomplete frames fail. The format has no
end marker, so removing whole records from the tail can leave a valid prefix.

## Scope

- Prices and sizes are synthetic. Volatility controls the size of a random
  walk in ticks. This simulator publishes aggregated depth and has no matching engine.
- The queue limit covers incremental updates per client and instrument.
  Control messages bypass it.
- In-process tests include gRPC and scheduling overhead. Use separate hosts
  to measure network effects. The example uses insecure local transport.
- To run sanitizers, configure a second build with
  `-DCMAKE_BUILD_TYPE=Debug -DMDD_SIM_ENABLE_ASAN=ON -DMDD_SIM_ENABLE_UBSAN=ON`.

[Wire protocol](proto/mdd.proto) · [Recovery rules](docs/protocol.md) ·
[Design](docs/design.md) · [Benchmark methodology](docs/benchmarks.md)
