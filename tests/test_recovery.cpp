#include <cstdint>
#include <string>

#include "client/apply_engine.h"
#include "common/crc32c.h"
#include "common/feed_validation.h"
#include "server/conflation.h"
#include "server/publisher.h"
#include "server/simulator.h"
#include "tests/test_util.h"

namespace {
using mdd::client::ApplyDecision;
using mdd::server::ClientConnection;

mdd::server::RuntimeConfig Config(uint32_t depth) {
  mdd::server::RuntimeConfig c;
  auto& x = c.instruments.emplace_back();
  x.instrument_id = "X";
  x.levels_per_side = 40;
  x.base_price = 10000;
  x.tick_size = 1;
  x.checksum_every_n = 2;
  x.checksum_depth = depth;
  return c;
}
mdd::ServerMsg Frame(const mdd::Incremental& inc) {
  mdd::ServerMsg msg;
  *msg.mutable_incremental() = inc;
  return msg;
}

int Checksums() {
  CHECK(mdd::common::Extend(0, "123456789") == 0xe3069283U);
  for (uint32_t depth : {1u, UINT32_MAX}) {
    mdd::server::Simulator sim(Config(depth), 42);
    mdd::client::ApplyEngine engine;
    engine.SetSubscribed("X", 1);
    auto snapshot = sim.BuildSnapshot("X");
    CHECK(engine.OnSnapshot(snapshot));
    auto corrupted = snapshot;
    corrupted.mutable_bids(3)->set_size(123456);
    bool mismatch = false;
    CHECK(engine.OnSnapshot(corrupted, &mismatch) == (depth == 1));
    CHECK(mismatch == (depth != 1));
    corrupted.mutable_bids(0)->set_size(123456);
    CHECK(!engine.OnSnapshot(corrupted, &mismatch) && mismatch);
    CHECK(engine.OnSnapshot(snapshot));
    auto one = sim.GenerateIncremental("X");
    CHECK(engine.OnIncremental(one).decision == ApplyDecision::kApplied);
    auto two = sim.GenerateIncremental("X");
    CHECK(two.has_book_crc32c());
    two.set_book_crc32c(two.book_crc32c() ^ 1);
    CHECK(engine.OnIncremental(two).reason == "CHECKSUM_MISMATCH");
    CHECK(!engine.GetState("X")->has_seq);
    CHECK(engine.BeginResync("X"));
    CHECK(engine.OnSnapshot(sim.BuildSnapshot("X")));
    auto mark = sim.BuildWatermark("X");
    CHECK(engine.OnWatermark(mark).decision == ApplyDecision::kApplied);
    mark.set_book_crc32c(mark.book_crc32c() ^ 1);
    CHECK(engine.OnWatermark(mark).reason == "CHECKSUM_MISMATCH");
    CHECK(!engine.GetState("X")->has_seq);
  }
  return 0;
}

int Queue() {
  mdd::server::Simulator sim(Config(UINT32_MAX), 42);
  mdd::ServerMsg base;
  base.set_generation(8);
  *base.mutable_snapshot() = sim.BuildSnapshot("X");
  ClientConnection queue("A", nullptr, 1);
  queue.EnableConflation();
  mdd::ServerMsg out;
  CHECK(queue.EnqueueReset("X", base));
  auto one = Frame(sim.GenerateIncremental("X"));
  // A full snapshot slot cannot accept a delta. Retry it after draining:
  // the rejection must leave the pending sequence unchanged.
  CHECK(!queue.Enqueue("X", one));
  CHECK(queue.PopNext(&out) && out.has_snapshot());
  auto two = Frame(sim.GenerateIncremental("X"));
  auto three = Frame(sim.GenerateIncremental("X"));
  auto mark = sim.BuildWatermark("X");
  CHECK(queue.Enqueue("X", one));
  CHECK(!queue.Enqueue("X", three));
  CHECK(queue.Enqueue("X", two));
  CHECK(!queue.Enqueue("X", three));  // no end-state provider
  CHECK(queue.Enqueue("X", three, [&] { return &mark; }));
  CHECK(queue.TotalPending() == 1 && queue.PopNext(&out));
  const auto& inc = out.incremental();
  CHECK(out.generation() == 8 && inc.conflated() && inc.prev_seq() == 0 && inc.seq() == 3);
  CHECK(inc.has_book_crc32c() && inc.book_crc32c() == mark.book_crc32c());
  CHECK(!mdd::common::Follows(inc, 0));
  mdd::client::ApplyEngine engine;
  engine.SetSubscribed("X", 1);
  CHECK(engine.OnSnapshot(base.snapshot()));
  CHECK(engine.OnIncremental(inc).reason == "GAP");
  auto malformed = inc;
  malformed.set_conflated(false);
  CHECK(engine.OnIncremental(malformed, true).reason == "GAP");
  CHECK(engine.OnIncremental(inc, true).decision == ApplyDecision::kApplied);
  auto state = engine.GetState("X");
  CHECK(state->book.Checksum(UINT32_MAX) == mark.book_crc32c());
  CHECK(queue.Enqueue("X", Frame(sim.GenerateIncremental("X"))));
  base.set_generation(9);
  *base.mutable_snapshot() = sim.BuildSnapshot("X");
  CHECK(queue.EnqueueReset("X", base));
  CHECK(queue.PopNext(&out) && out.generation() == 9 && out.has_snapshot());
  auto stale = Frame(sim.GenerateIncremental("X"));
  stale.set_generation(8);
  CHECK(!queue.Enqueue("X", stale));
  return 0;
}

int ClearAndOracle() {
  mdd::Incremental a, b;
  a.set_instrument_id("X");
  a.set_seq(1);
  b.set_instrument_id("X");
  b.set_seq(2);
  b.set_prev_seq(1);
  auto add = [](mdd::Incremental& m, mdd::Side side, mdd::DeltaOp op, int price, int size) {
    auto* u = m.add_updates();
    u->set_side(side);
    u->set_op(op);
    u->set_price(price);
    u->set_size(size);
  };
  add(a, mdd::SIDE_BID, mdd::DELTA_OP_UPSERT, 10, 2);
  add(a, mdd::SIDE_ASK, mdd::DELTA_OP_UPSERT, 15, 3);
  add(b, mdd::SIDE_BID, mdd::DELTA_OP_CLEAR, 0, 0);
  add(b, mdd::SIDE_BID, mdd::DELTA_OP_UPSERT, 11, 3);
  add(b, mdd::SIDE_BID, mdd::DELTA_OP_UPSERT, 11, 9);
  add(b, mdd::SIDE_ASK, mdd::DELTA_OP_REMOVE, 15, 0);
  mdd::server::OrderBook oracle;
  for (const auto* item : {&a, &b})
    for (const auto& d : item->updates()) CHECK(oracle.Apply(mdd::server::FromProto(d)));
  auto original = a.SerializeAsString();
  CHECK(!mdd::server::MergeTail(a, b, 2, nullptr));
  CHECK(a.SerializeAsString() == original);
  CHECK(mdd::server::MergeTail(a, b, 3, nullptr));
  CHECK(a.updates_size() == 3 && a.updates(0).op() == mdd::DELTA_OP_CLEAR);
  mdd::client::OrderBookView view;
  CHECK(view.ApplyIncremental(a, nullptr));
  CHECK(view.TopBids(99).size() == 1 && view.TopBids(1)[0].size == 9 && view.TopAsks(1).empty());
  CHECK(view.Checksum(UINT32_MAX) ==
        mdd::common::BookChecksum(oracle.Bids(), oracle.Asks(), UINT32_MAX));
  return 0;
}
}  // namespace
int main() { return Checksums() || Queue() || ClearAndOracle(); }
