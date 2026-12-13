#include <memory>
#include <string>

#include "common/metrics.h"
#include "server/publisher.h"
#include "server/subscription_manager.h"
#include "tests/test_util.h"

namespace {

// ClientConnection never dereferences its stream pointer outside WriteLoop,
// so queue behavior is unit-testable with a null stream.
constexpr size_t kQueueLimit = 4;

mdd::ServerMsg MakeIncrementalMsg(const std::string& instrument_id, uint64_t seq) {
  mdd::ServerMsg msg;
  auto* incremental = msg.mutable_incremental();
  incremental->set_instrument_id(instrument_id);
  incremental->set_seq(seq);
  incremental->set_prev_seq(seq - 1);
  return msg;
}

mdd::Incremental MakeIncremental(const std::string& instrument_id, uint64_t seq) {
  mdd::Incremental incremental;
  incremental.set_instrument_id(instrument_id);
  incremental.set_seq(seq);
  incremental.set_prev_seq(seq - 1);
  auto* update = incremental.add_updates();
  update->set_side(mdd::SIDE_BID);
  update->set_op(mdd::DELTA_OP_UPSERT);
  update->set_price(100);
  update->set_size(1);
  return incremental;
}

int TestIncrementalQueueBound() {
  mdd::server::ClientConnection connection("c1", nullptr, kQueueLimit);

  for (uint64_t seq = 1; seq <= kQueueLimit; ++seq) {
    CHECK(connection.Enqueue("X", MakeIncrementalMsg("X", seq)));
  }
  CHECK(!connection.Enqueue("X", MakeIncrementalMsg("X", kQueueLimit + 1)));
  CHECK(connection.TotalPending() == kQueueLimit);
  return 0;
}

int TestControlBypassesBound() {
  mdd::server::ClientConnection connection("c1", nullptr, kQueueLimit);

  for (uint64_t seq = 1; seq <= kQueueLimit; ++seq) {
    CHECK(connection.Enqueue("X", MakeIncrementalMsg("X", seq)));
  }

  // Control messages must never be silently discarded by the bound.
  mdd::ServerMsg pong;
  pong.mutable_pong()->set_server_timestamp_ns(1);
  CHECK(connection.Enqueue("__control__", pong));
  CHECK(connection.TotalPending() == kQueueLimit + 1);
  return 0;
}

int TestDeliveryWindow() {
  mdd::server::ClientConnection connection("c", nullptr, 2);
  connection.SetWindow(1);
  CHECK(connection.Enqueue("X", MakeIncrementalMsg("X", 1)));
  CHECK(connection.Enqueue("X", MakeIncrementalMsg("X", 2)));
  mdd::ServerMsg out;
  CHECK(connection.PopNext(&out) && out.delivery_id() == 1);
  CHECK(!connection.Acknowledge(2));  // queued but not sent
  mdd::ServerMsg pong;
  pong.mutable_pong();
  CHECK(connection.Enqueue("__control__", pong));
  CHECK(connection.PopNext(&out) && out.has_pong() && !out.delivery_id());
  mdd::ServerMsg replacement;
  replacement.mutable_snapshot()->set_instrument_id("X");
  replacement.mutable_snapshot()->set_snapshot_seq(3);
  CHECK(connection.EnqueueReset("X", replacement));
  CHECK(connection.Acknowledge(1));
  CHECK(!connection.Acknowledge(1));
  CHECK(connection.PopNext(&out) && out.has_snapshot() && out.delivery_id() == 2);
  CHECK(connection.Enqueue("X", MakeIncrementalMsg("X", 4)));
  connection.Close();
  CHECK(!connection.PopNext(&out));
  return 0;
}

int TestControlLimit() {
  mdd::server::ClientConnection connection("c1", nullptr, 1);
  mdd::ServerMsg pong;
  pong.mutable_pong();
  for (int i = 0; i < 256; ++i) CHECK(connection.Enqueue("__control__", pong));
  CHECK(!connection.Enqueue("__control__", pong));
  CHECK(connection.IsClosed());
  CHECK(connection.TotalPending() == 256);
  return 0;
}

int TestEnqueueResetReplacesQueue() {
  mdd::server::ClientConnection connection("c1", nullptr, kQueueLimit);

  CHECK(connection.Enqueue("X", MakeIncrementalMsg("X", 1)));
  CHECK(connection.Enqueue("X", MakeIncrementalMsg("X", 2)));

  mdd::ServerMsg snapshot_msg;
  snapshot_msg.mutable_snapshot()->set_instrument_id("X");
  snapshot_msg.mutable_snapshot()->set_snapshot_seq(50);
  CHECK(connection.EnqueueReset("X", snapshot_msg));
  CHECK(connection.TotalPending() == 1);

  mdd::ServerMsg popped;
  CHECK(connection.PopNext(&popped));
  CHECK(popped.has_snapshot());
  CHECK(popped.snapshot().snapshot_seq() == 50);

  connection.Close();
  CHECK(!connection.PopNext(&popped));
  return 0;
}

int TestPopOrderAndDrain() {
  mdd::server::ClientConnection connection("c1", nullptr, kQueueLimit);
  CHECK(connection.Enqueue("X", MakeIncrementalMsg("X", 1)));
  CHECK(connection.Enqueue("X", MakeIncrementalMsg("X", 2)));

  mdd::ServerMsg popped;
  CHECK(connection.PopNext(&popped));
  CHECK(popped.incremental().seq() == 1);
  CHECK(connection.PopNext(&popped));
  CHECK(popped.incremental().seq() == 2);

  // Closed connections drain remaining messages before reporting exhaustion.
  CHECK(connection.Enqueue("X", MakeIncrementalMsg("X", 3)));
  connection.Close();
  CHECK(!connection.Enqueue("X", MakeIncrementalMsg("X", 4)));
  CHECK(connection.PopNext(&popped));
  CHECK(popped.incremental().seq() == 3);
  CHECK(!connection.PopNext(&popped));
  return 0;
}

int TestWatermarkOrderingAndUnsubscribe() {
  mdd::server::ClientConnection connection("c1", nullptr, 1);
  mdd::ServerMsg mark;
  mark.mutable_watermark()->set_instrument_id("X");
  mark.mutable_watermark()->set_seq(1);
  CHECK(connection.Enqueue("X", mark));
  CHECK(connection.Enqueue("X", MakeIncrementalMsg("X", 2)));
  CHECK(connection.Enqueue("X", mark));
  CHECK(connection.TotalPending() == 1);
  mdd::ServerMsg out;
  CHECK(connection.PopNext(&out));
  CHECK(out.has_incremental());
  CHECK(connection.Enqueue("X", mark));
  CHECK(connection.Enqueue("Y", MakeIncrementalMsg("Y", 1)));
  mdd::ServerMsg unsub;
  unsub.mutable_unsubscribed()->set_instrument_id("X");
  CHECK(connection.Enqueue("__control__", unsub));
  CHECK(connection.TotalPending() == 2);
  CHECK(connection.PopNext(&out) && out.incremental().instrument_id() == "Y");
  CHECK(connection.PopNext(&out) && out.has_unsubscribed());
  return 0;
}

int TestPublisherBackpressureDropAndReset() {
  mdd::server::SubscriptionManager subscriptions;
  mdd::server::Publisher publisher(&subscriptions);
  publisher.SetSnapshotProvider(
      [](const std::string& instrument_id, bool is_reset, const std::string& reason) {
        mdd::Snapshot snapshot;
        snapshot.set_instrument_id(instrument_id);
        snapshot.set_snapshot_seq(3);
        snapshot.set_is_reset(is_reset);
        snapshot.set_reason(reason);
        return snapshot;
      });

  subscriptions.AddClient("c1");
  CHECK(subscriptions.Subscribe("c1", "X", 10, 1));
  auto connection = publisher.RegisterClient("c1", nullptr, 2);

  publisher.PublishIncremental(MakeIncremental("X", 1));
  publisher.PublishIncremental(MakeIncremental("X", 2));
  CHECK(connection->TotalPending() == 2);

  const auto before = mdd::common::GlobalMetrics().Snapshot();
  // No fourth update. The final published state must still reach this client.
  publisher.PublishIncremental(MakeIncremental("X", 3));
  CHECK(connection->TotalPending() == 1);
  const auto after = mdd::common::GlobalMetrics().Snapshot();
  CHECK(after.total_backpressure_drops - before.total_backpressure_drops == 1);
  CHECK(after.total_superseded - before.total_superseded == 2);

  mdd::ServerMsg popped;
  CHECK(connection->PopNext(&popped));
  CHECK(popped.has_snapshot());
  CHECK(popped.snapshot().is_reset());
  CHECK(popped.snapshot().snapshot_seq() == 3);
  CHECK(popped.snapshot().reason() == "BACKPRESSURE_RECOVERY");

  publisher.UnregisterClient("c1");
  return 0;
}

}  // namespace

int main() {
  if (TestDeliveryWindow() != 0) return 1;
  if (TestIncrementalQueueBound() != 0) return 1;
  if (TestControlLimit() != 0) return 1;
  if (TestControlBypassesBound() != 0) return 1;
  if (TestEnqueueResetReplacesQueue() != 0) return 1;
  if (TestPopOrderAndDrain() != 0) return 1;
  if (TestWatermarkOrderingAndUnsubscribe() != 0) return 1;
  if (TestPublisherBackpressureDropAndReset() != 0) return 1;

  std::cout << "test_publisher passed\n";
  return 0;
}
