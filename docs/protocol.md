# Stream and recording contracts

[Wire schema](../proto/mdd.proto) · [Server](../server/market_data_service.cpp) ·
[Client](../client/apply_engine.cpp)

## Stream

A connection uses one bidirectional `MarketDataService.Stream` RPC.
Both peers advertise capabilities at schema version 1. A higher client
version receives `UNSUPPORTED_SCHEMA`. The optional `watermark` field
is additive. Old peers cannot rely on quiet-period gap detection.

| Input | Action |
| --- | --- |
| Subscribe | Send the full book at sequence S. Requested depth affects display only. |
| Snapshot | Require ordered, unique prices per side, nonnegative prices and positive sizes. Reject a lower sequence within the subscription. A valid snapshot replaces both sides and clears pending recovery. |
| Incremental | Require `prev_seq == S` and `seq == S + 1`. Validate every delta before changing any level. |
| Gap, duplicate, invalid batch or missing baseline | Request one resync. Ignore incrementals while waiting. An invalid replacement snapshot triggers another request. |
| Watermark | Request a snapshot if the latest generated sequence exceeds S or there is no baseline. A watermark never advances the book. |
| Unsubscribe | Clear the local book immediately. Purge pending data on the server and acknowledge on the control queue. |
| Disconnect | Clear books and sequence state. Replay desired subscriptions on reconnect. A restarted server may have lower sequence numbers. |

Bids descend and asks ascend. A price level beyond the requested depth
can become visible after a removal, which is why every baseline includes
the full book. Errors include `UNKNOWN_INSTRUMENT`, `ALREADY_SUBSCRIBED`,
`NOT_SUBSCRIBED` and `EMPTY_MESSAGE`. Ping and pong echo a client timestamp.

The server limits each instrument queue to 256 pending messages by default.
A pending snapshot occupies one slot. A watermark yields its slot to data.
The separate control queue holds up to 256 replies. Overflow cancels the
stream. The client outbound command queue and transport buffers have no
application-level byte limit.

## Leaving and rejoining the same instrument

The client assigns a new nonzero generation on every activation. The
application can reuse its subscription ID. Calling Subscribe again for
an already desired instrument is a no-op. Unsubscribe first to change depth.

The server tags snapshots, updates and watermarks as it removes them
from the instrument queue. Unsubscribe removes that queue, but cannot
recall messages already in a write. A message from the previous generation
cannot mutate the new book or trigger a resync. The client checks the
generation under the same lock as subscription changes, including after
any artificial processing delay. A callback for an already committed event
may still finish after unsubscribe.

**Upgrade the server first.** The new server accepts legacy subscriptions
with generation zero. New clients reject untagged data with
`MISSING_GENERATION` and cancel the RPC. The source recording has no
client-specific envelope, so this change leaves MDD2 unchanged.

## When a stream goes silent

The CLI uses `--read_timeout_ms 5000` by default. Zero disables the timer.
Library users opt in through `ClientSessionOptions::read_timeout_ms`.
After half an interval without a read, the monitor queues a ping. A
second half without any message triggers best-effort cancellation.
The reconnect loop clears local state and requests new snapshots.

[gRPC keepalive](https://grpc.io/docs/guides/keepalive/) checks the
underlying connection. This timer observes application messages and uses
[TryCancel](https://grpc.github.io/grpc/cpp/classgrpc_1_1_client_context.html)
from a separate thread so a blocked writer need not finish first.
A slow callback can cause a timeout. A healthy pong or a busy second
instrument can mask a stalled price source. This is a stream-wide check.

The [scripted peer test](../tests/test_stream_lifecycle.cpp) delivers a
late snapshot, watermark and delta after a rejoin. Another case reads
pings but stops responding, then returns a lower baseline on the new
stream. The client must recover once and accept that baseline.

## Limiting outstanding deliveries

`--max_inflight N` is optional on the client and load tester. The first
ClientHello requests a per-stream limit. The default of zero leaves
flow control to gRPC. When enabled, the server numbers data deliveries
from one on each new RPC. The client reports `consumed_through` after
handling each snapshot, update or watermark, including callbacks.

A receipt means the client finished handling a message. It does not
prove that the delta was valid or applied. A stale generation or a gap
must still release its slot, or the replacement snapshot could be blocked.
The server rejects duplicate, regressive or future receipts. Control replies
remain writable when all data slots are occupied. A client requesting a
window rejects unnumbered data with `MISSING_DELIVERY_ID`.

The limit covers all instruments on that stream. A slow handler for one
symbol can consume capacity that another symbol needs. A peer that
answers pings but never returns delivery credit can stall data progress.

## Recordings

[Recorder and reader](../common/recording.cpp) · [Replay](../tools/replay.cpp)

A recording begins with a baseline for each instrument. Events are captured
before simulated delivery loss, so replay verifies source state. The file
cannot reconstruct what an individual client received.

| Part | Bytes |
| --- | --- |
| Header | ASCII `MDD2` |
| Each event | Little-endian uint32 length followed by a protobuf `RecordedEvent`, at most 64 MiB |
| Footer | Zero uint32, uint64 event count, uint32 CRC32C, all little-endian |

The checksum covers every encoded length and payload in order. The
[LevelDB log format](https://github.com/google/leveldb/blob/main/doc/log_format.md)
uses checksums for individual records. A checksum on a surviving record
cannot identify a missing whole tail, so this format also requires a footer
at EOF. A partial recording fails verification even at a frame boundary.
The checksum detects accidental corruption. It provides no authentication
or guarantee that data survived a power failure.

`mdd_replay --strict` requires a verified footer. It fails on sequence
gaps, invalid data, inconsistent same-sequence snapshots and invalid final
levels. Crossed final books are counted separately because the simulator
configuration permits them. Legacy files can be inspected without
`--strict` and produce a warning about unknown completeness.
