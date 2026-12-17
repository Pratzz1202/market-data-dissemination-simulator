# How the feed stays consistent

One simulation thread per instrument updates a price-level book. A
per-instrument lock covers generation, recording, subscriber lookup and
enqueue. Subscribe and resync take the same lock. Without that ordering,
a snapshot built at sequence 40 could replace an already queued update 41.

A client has one bidirectional gRPC stream. Its server writer rotates
among ready instruments. Each nonempty queue has one entry in the rotation.
The writer removes a message under the queue mutex and releases it before
calling gRPC. A blocked write can delay all instruments on that stream.
Other clients have separate writers.

## A dropped final update

Suppose the client has sequence 40. The simulator generates 41, suppresses
its publication, then has no new price change. Checking only the predecessor
of the next delta cannot reveal the gap.

```mermaid
sequenceDiagram
  participant S as Simulator
  participant Q as Publisher
  participant C as Client
  S->>Q: Snapshot at 40
  Q->>C: Install book at 40
  S->>S: Generate and record 41, suppress update
  S->>Q: Watermark 41
  Q->>C: Watermark 41
  C->>S: Resync, last applied 40
  S->>Q: Replace pending data with snapshot at 41
  Q->>C: Install book at 41
```

[Nasdaq MoldUDP64](https://nasdaqtrader.com/content/technicalsupport/specifications/dataproducts/moldudp64.pdf)
uses heartbeats to expose loss when activity is low. Here the watermark
carries the **last generated** sequence for one instrument. It travels on
the same ordered stream. The simulator checks every 250 ms, including
between ticks of slower instruments. Four checks per second are a study
setting. They put the expected age near 125 ms during sustained loss if
repairs are immediate and evenly spaced.

A watermark waits for an empty instrument queue, skipping a check if
data is pending. A later incremental can replace a pending watermark
because its predecessor also signals a gap. Sequence checks require a
working stream. The separate
[read timeout](protocol.md#when-a-stream-goes-silent) covers silence
across the entire stream. Neither provides a per-instrument deadline.

## What to discard

[Costa, Codreanu and Ephremides](https://arxiv.org/pdf/1506.08637)
study replacing waiting status updates with fresher ones. An order book
delta depends on earlier deltas. Keeping only the last one could silently
lose an update at a different price. By default on overflow the publisher
builds a full snapshot immediately, reuses it for affected clients in that
publish cycle and replaces only their pending data for that instrument.
The [conflation policy](protocol.md#conflation-on-overflow) merges
contiguous changes at the tail of a full queue when possible.
No additional tick is required. A message already in a gRPC write cannot
be recalled.

[CME's recovery procedure](https://cmegroupclientsite.atlassian.net/wiki/spaces/EPICSANDBOX/pages/457672425/MDP%2B3.0%2B-%2BMBP%2Band%2BMBOFD%2BMarket%2BRecovery)
relates a recovery snapshot to the incremental sequence it covers.
Here the server serializes the handoff on one stream. Real multicast
recovery can require caching updates from a separate channel.

## Where the queue ends

A [TCP comparison](resources.md) showed a slow reader falling behind
even though the publisher never filled its queue. Once data enters
gRPC, replacing the publisher queue cannot remove those earlier writes.

The optional [delivery window](protocol.md#limiting-outstanding-deliveries)
borrows the idea of limiting unacknowledged deliveries from
[RabbitMQ consumer prefetch](https://www.rabbitmq.com/docs/confirms).
When the window fills, the writer stops taking data from the queue.
Unsent messages remain eligible for replacement by a snapshot.

Three numbers answer different questions.

| Number | Scope | Question |
| --- | --- | --- |
| Book sequence | Instrument | Can the next delta apply? |
| Generation | Subscription activation | Is this message still for my subscription? |
| Delivery ID | RPC | How many messages has the reader finished handling? |

The [integration test](../tests/test_integration.cpp) skips every fifth
incremental with one outstanding delivery allowed. It compares both sides
of the client book against a second same-seed simulator without drops,
at each repair and again on the first subsequent update. This checks the
delivery and recovery path. Both instances share the same generator.

## What the counters mean

| Measurement | Counted when |
| --- | --- |
| Simulated loss | A generated incremental is withheld from one subscribed client |
| Backpressure drop | An incoming incremental requires a reset after the queue refuses it |
| Superseded | A snapshot removes an earlier queued incremental |
| Resync served | A requested replacement snapshot enters a client queue |
| Applied | A client validates and commits a message to its local book |

[gRPC flow control](https://grpc.io/docs/guides/flow-control/) allows buffering
after a write. A reader receipt confirms that handling finished. Memory
use still depends on book depth, active subscriptions and transport buffers.

[Aquilina, Budish and O'Neill](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=3636323)
use exchange messages to observe failed actions that book data omits.
The analogous measurement issue here is that a final book conceals
missed transitions. The [study](benchmarks.md) counts generated sequences
even when no client applies them. It cannot infer trading races, fills
or economic advantage from synthetic quote traffic.
