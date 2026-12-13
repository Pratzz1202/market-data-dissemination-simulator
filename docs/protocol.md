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
application-level byte limit. A rapid unsubscribe and resubscribe can still
encounter in-flight messages because data carries no subscription generation.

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
