# Market data dissemination simulator

[![CI](https://github.com/Pratzz1202/market-data-dissemination-simulator/actions/workflows/ci.yml/badge.svg)](https://github.com/Pratzz1202/market-data-dissemination-simulator/actions/workflows/ci.yml)

A C++20 server publishes synthetic order book depth over bidirectional
gRPC. Each client rebuilds the book from a full snapshot and sequenced
changes. The simulator measures what clients actually apply when the
publisher skips updates or one reader falls behind.

## How stale is a slow client's book?

One reader took an extra 5 ms per incremental on a 1,000-update/s feed.
Three others read at full speed. In the [original in-process test](docs/benchmarks.md),
shrinking the queue from 256 messages to four cut the delayed reader's
mean book age from 139 ms to 8 ms. **Over TCP it stayed about two seconds
behind with either queue.** Writes completed while data waited downstream.

The publisher can now limit how many data messages it sends before the
reader reports progress. These are medians from eight TCP loopback runs
per setting, each with four queue slots and a three-second measurement window.

| Max outstanding | Slow reader's mean book age | CPU (% of one core) | Loopback traffic | Updates applied by all four |
| ---: | ---: | ---: | ---: | ---: |
| Off | 2,004.70 ms | 21.51% | 551 kB/s | 0% |
| 1 | 3.23 ms | 42.95% | 1,106 kB/s | 16.63% |
| 4 | 12.90 ms | 42.33% | 1,085 kB/s | 19.45% |
| 16 | 43.02 ms | 42.38% | 1,076 kB/s | 19.47% |

With the limit off, the delayed client was still reading warmup data.
With it on, snapshots restored the latest book but skipped intervening
changes. None of these settings delivered every event to the slow reader.

[CPU and TCP measurements](docs/resources.md) · [Recovery design](docs/design.md) ·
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
  --incremental_processing_delay_ms 5 --queue_limit_per_instrument 4 \
  --loopback --max_inflight 4
```

Set `--max_inflight 0` for the control. Remove `--loopback` to use
in-process gRPC. Run `python3 tools/recovery_study.py --transport
loopback --windows > build/windows.csv` to repeat the full TCP sweep.

## Measuring recovery costs

Run the [burst and recovery experiments](docs/experiments.md) with configurable
snapshot work, bounded latency histograms, live CRC32C checks, optional
queue conflation and cumulative receipts. The historical table above uses
the earlier generator and delays only incremental messages. The
[Linux recovery study](docs/linux-recovery/README.md) varies snapshot cost,
queue capacity and outstanding deliveries independently.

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

## Can old messages corrupt a new subscription?

The client assigns a new generation on every rejoin. The
[lifecycle test](tests/test_stream_lifecycle.cpp) sends a stale snapshot,
watermark and delta after reusing a subscription ID. It also tests a
silent server and a reconnect to a lower sequence number. The CLI uses
a five-second read timeout. [Compatibility and limits](docs/protocol.md)
explain when another instrument can mask a stall.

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
Experiments use in-process gRPC or TCP loopback. Application-level drops
remove source messages. Linux netem impairs packets below TCP instead.
They establish no latency bound for a network or a live exchange.
The example uses insecure local transport.

[Contributing](CONTRIBUTING.md) · [MIT license](LICENSE)
