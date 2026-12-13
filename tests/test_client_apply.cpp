#include "client/apply_engine.h"
#include "tests/test_util.h"

namespace {

mdd::Snapshot BuildSnapshot(const std::string& instrument_id, uint64_t seq) {
  mdd::Snapshot snapshot;
  snapshot.set_instrument_id(instrument_id);
  snapshot.set_snapshot_seq(seq);

  auto* bid = snapshot.add_bids();
  bid->set_price(10000);
  bid->set_size(10);

  auto* ask = snapshot.add_asks();
  ask->set_price(10001);
  ask->set_size(12);
  return snapshot;
}

mdd::Incremental BuildIncremental(const std::string& instrument_id, uint64_t prev, uint64_t seq) {
  mdd::Incremental inc;
  inc.set_instrument_id(instrument_id);
  inc.set_prev_seq(prev);
  inc.set_seq(seq);

  auto* update = inc.add_updates();
  update->set_side(mdd::SIDE_BID);
  update->set_op(mdd::DELTA_OP_UPSERT);
  update->set_price(9999);
  update->set_size(15);
  return inc;
}

int TestHappyPath() {
  mdd::client::ApplyEngine engine;
  engine.SetSubscribed("BTC-USD", 10);

  engine.OnSnapshot(BuildSnapshot("BTC-USD", 100));

  auto result = engine.OnIncremental(BuildIncremental("BTC-USD", 100, 101));
  CHECK(result.decision == mdd::client::ApplyDecision::kApplied);

  const auto state = engine.GetState("BTC-USD");
  CHECK(state.has_value());
  CHECK(state->last_seq == 101);
  CHECK(state->has_seq);
  return 0;
}

int TestGapDetection() {
  mdd::client::ApplyEngine engine;
  engine.SetSubscribed("BTC-USD", 10);
  engine.OnSnapshot(BuildSnapshot("BTC-USD", 200));

  auto result = engine.OnIncremental(BuildIncremental("BTC-USD", 198, 201));
  CHECK(result.decision == mdd::client::ApplyDecision::kNeedResync);
  CHECK(result.reason == "GAP");
  CHECK(result.expected_prev == 200);
  CHECK(result.got_prev == 198);
  return 0;
}

int TestDuplicateDetection() {
  mdd::client::ApplyEngine engine;
  engine.SetSubscribed("ETH-USD", 10);
  engine.OnSnapshot(BuildSnapshot("ETH-USD", 10));

  auto result = engine.OnIncremental(BuildIncremental("ETH-USD", 10, 10));
  CHECK(result.decision == mdd::client::ApplyDecision::kNeedResync);
  CHECK(result.reason == "OUT_OF_ORDER_OR_DUPLICATE");
  return 0;
}

int TestWatermarkAndReconnect() {
  mdd::client::ApplyEngine engine;
  mdd::Watermark mark;
  mark.set_instrument_id("X");
  mark.set_seq(11);
  using Decision = mdd::client::ApplyDecision;
  CHECK(engine.OnWatermark(mark).decision == Decision::kIgnored);
  engine.SetSubscribed("X", 10);
  CHECK(engine.OnWatermark(mark).decision == Decision::kNeedResync);
  CHECK(engine.OnSnapshot(BuildSnapshot("X", 10)));
  CHECK(!engine.OnSnapshot(BuildSnapshot("X", 9)));
  CHECK(engine.OnWatermark(mark).expected_prev == 10);
  CHECK(engine.BeginResync("X"));
  CHECK(engine.OnWatermark(mark).decision == Decision::kIgnored);
  CHECK(engine.OnSnapshot(BuildSnapshot("X", 11)));
  CHECK(engine.OnWatermark(mark).decision == Decision::kIgnored);
  engine.OnDisconnect();
  CHECK(!engine.GetState("X")->has_seq);
  CHECK(engine.OnSnapshot(BuildSnapshot("X", 1)));
  return 0;
}

int TestAtomicRecovery() {
  using mdd::client::ApplyDecision;
  mdd::client::ApplyEngine engine;
  engine.SetSubscribed("X", 10);
  CHECK(engine.OnSnapshot(BuildSnapshot("X", 10)));
  auto invalid = BuildIncremental("X", 10, 11);
  auto* delta = invalid.add_updates();
  delta->set_side(mdd::SIDE_UNSPECIFIED);
  delta->set_op(mdd::DELTA_OP_CLEAR);
  CHECK(engine.OnIncremental(invalid).decision == ApplyDecision::kNeedResync);
  const auto state = engine.GetState("X");
  CHECK(state.has_value() && state->last_seq == 10);
  CHECK(state->book.TopBids(10).size() == 1);
  CHECK(state->book.TopAsks(10).size() == 1);
  CHECK(state->book.TopBids(0).empty());
  CHECK(engine.OnIncremental(BuildIncremental("X", 10, 12)).decision == ApplyDecision::kNeedResync);
  CHECK(engine.BeginResync("X"));
  CHECK(!engine.BeginResync("X"));
  CHECK(engine.OnIncremental(BuildIncremental("X", 10, 11)).decision == ApplyDecision::kIgnored);
  auto bad_snapshot = BuildSnapshot("X", 12);
  bad_snapshot.mutable_bids(0)->set_size(-1);
  CHECK(!engine.OnSnapshot(bad_snapshot));
  CHECK(engine.GetState("X")->last_seq == 10);
  CHECK(engine.OnSnapshot(BuildSnapshot("X", 12)));
  CHECK(engine.OnIncremental(BuildIncremental("X", 12, 13)).decision == ApplyDecision::kApplied);
  engine.OnUnsubscribed("X");
  CHECK(!engine.OnSnapshot(BuildSnapshot("X", 14)));
  CHECK(!engine.BeginResync("X"));
  CHECK(!engine.GetState("X")->subscribed);
  return 0;
}

}  // namespace

int main() {
  if (TestWatermarkAndReconnect() != 0) return 1;
  if (TestAtomicRecovery() != 0) return 1;
  if (TestHappyPath() != 0) return 1;
  if (TestGapDetection() != 0) return 1;
  if (TestDuplicateDetection() != 0) return 1;

  std::cout << "test_client_apply passed\n";
  return 0;
}
