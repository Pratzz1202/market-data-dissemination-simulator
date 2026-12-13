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
because its predecessor also signals a gap. The timer cannot detect a
stalled simulator or a blocked transport. There is no recovery deadline.

## What to discard

[Costa, Codreanu and Ephremides](https://arxiv.org/pdf/1506.08637)
study replacing waiting status updates with fresher ones. An order book
delta depends on earlier deltas. Keeping only the last one could silently
lose an update at a different price. On overflow the publisher instead
builds a full snapshot immediately, reuses it for affected clients in that
publish cycle and replaces only their pending data for that instrument.
No additional tick is required. A message already in a gRPC write cannot
be recalled.

[CME's recovery procedure](https://cmegroupclientsite.atlassian.net/wiki/spaces/EPICSANDBOX/pages/457672425/MDP%2B3.0%2B-%2BMBP%2Band%2BMBOFD%2BMarket%2BRecovery)
relates a recovery snapshot to the incremental sequence it covers.
Here the server serializes the handoff on one stream. Real multicast
recovery can require caching updates from a separate channel.

## What the counters mean

| Measurement | Counted when |
| --- | --- |
| Simulated loss | A generated incremental is withheld from one subscribed client |
| Backpressure drop | An incoming incremental finds a full queue |
| Superseded | A snapshot removes an earlier queued incremental |
| Resync served | A requested replacement snapshot enters a client queue |
| Applied | A client validates and commits a message to its local book |

A server enqueue is not a receipt. [gRPC flow control](https://grpc.io/docs/guides/flow-control/)
allows buffering after a write. Count-based limits also leave memory
dependent on book depth, active subscriptions and transport buffers.

[Aquilina, Budish and O'Neill](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=3636323)
use exchange messages to observe failed actions that book data omits.
The analogous measurement issue here is that a final book conceals
missed transitions. The [study](benchmarks.md) counts generated sequences
even when no client applies them. It cannot infer trading races, fills
or economic advantage from synthetic quote traffic.
