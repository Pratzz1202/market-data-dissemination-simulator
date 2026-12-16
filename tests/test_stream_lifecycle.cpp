#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <thread>

#include "client/client_session.h"
#include "tests/test_util.h"

namespace mdd::client {

struct ClientSessionTestPeer {
  static void SetInvalidSnapshotRetries(ClientSession& session, const std::string& instrument_id,
                                        uint64_t retries) {
    std::lock_guard<std::mutex> lock(session.desired_mu_);
    auto it = session.desired_subscriptions_.find(instrument_id);
    if (it != session.desired_subscriptions_.end()) {
      it->second.invalid_snapshot_retries = retries;
    }
  }
};

}  // namespace mdd::client

namespace {
using namespace std::chrono_literals;

template <typename Predicate>
bool Wait(Predicate ready) {
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (!ready() && std::chrono::steady_clock::now() < deadline) std::this_thread::sleep_for(5ms);
  return ready();
}

mdd::ServerMsg Image(uint64_t generation, uint64_t seq) {
  mdd::ServerMsg msg;
  msg.set_generation(generation);
  msg.mutable_snapshot()->set_instrument_id("X");
  msg.mutable_snapshot()->set_snapshot_seq(seq);
  return msg;
}

// Script in-flight messages that a normal queue purge can no longer recall.
class Peer final : public mdd::MarketDataService::Service {
 public:
  bool stall_first = false;
  std::atomic<int> connections{0}, pings{0}, repairs{0};

  grpc::Status Stream(grpc::ServerContext*,
                      grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream) override {
    const int attempt = ++connections;
    uint64_t previous = 0;
    mdd::ClientMsg req;
    while (stream->Read(&req)) {
      if (req.has_resync_request()) ++repairs;
      if (req.has_ping()) {
        ++pings;
        if (!stall_first || attempt != 1) {
          mdd::ServerMsg pong;
          pong.mutable_pong()->set_client_timestamp_ns(req.ping().client_timestamp_ns());
          if (!stream->Write(pong)) break;
        }
      }
      if (!req.has_subscribe()) continue;
      const auto gen = req.subscribe().generation();
      if (previous == 0) {
        previous = gen;
        if (!stream->Write(Image(gen, attempt == 1 ? 50 : 1))) break;
        continue;
      }
      if (!stream->Write(Image(previous, 100)) || !stream->Write(Image(gen, 2))) break;
      mdd::ServerMsg stale;
      stale.set_generation(previous);
      stale.mutable_watermark()->set_instrument_id("X");
      stale.mutable_watermark()->set_seq(101);
      if (!stream->Write(stale)) break;
      auto* inc = stale.mutable_incremental();
      inc->set_instrument_id("X");
      inc->set_prev_seq(2);
      inc->set_seq(3);
      auto* update = inc->add_updates();
      update->set_side(mdd::SIDE_BID);
      update->set_op(mdd::DELTA_OP_UPSERT);
      update->set_price(100);
      update->set_size(99);
      if (!stream->Write(stale)) break;
      stale.set_generation(gen);
      update->set_size(7);
      if (!stream->Write(stale)) break;
    }
    return grpc::Status::OK;
  }
};

int Exercise(bool stall) {
  Peer peer;
  peer.stall_first = stall;
  grpc::ServerBuilder builder;
  builder.RegisterService(&peer);
  auto server = builder.BuildAndStart();
  CHECK(server);
  mdd::client::ClientSessionOptions options;
  options.channel_override = server->InProcessChannel(grpc::ChannelArguments{});
  options.verbose = false;
  options.read_timeout_ms = stall ? 400 : 0;
  options.reconnect_delay_ms = 10;
  std::atomic<int> timeouts{0}, images{0}, deltas{0};
  std::atomic<uint64_t> seq{0};
  std::atomic<int64_t> size{0};
  mdd::client::ClientSession client(options);
  mdd::client::ClientSessionCallbacks cb;
  cb.on_snapshot = [&](const mdd::Snapshot& s) {
    ++images;
    seq = s.snapshot_seq();
  };
  cb.on_error = [&](const std::string& code) {
    if (code == "STREAM_TIMEOUT") ++timeouts;
  };
  cb.on_incremental_msg = [&](const mdd::Incremental& inc) {
    ++deltas;
    size = inc.updates(0).size();
  };
  client.SetCallbacks(std::move(cb));
  client.Subscribe("X", 5, 77);
  client.Start();
  const bool first = Wait([&] { return seq == 50; });
  if (!stall) {
    client.Unsubscribe("X");
    client.Subscribe("X", 5, 77);  // reuse the application identifier
  }
  const bool recovered = Wait([&] { return stall ? seq == 1 && peer.pings >= 3 : size == 7; });
  client.Stop();
  server->Shutdown();
  CHECK(first && recovered);
  CHECK(images == 2);
  CHECK(deltas == (stall ? 0 : 1));
  CHECK(timeouts == (stall ? 1 : 0));
  CHECK(peer.connections == (stall ? 2 : 1));
  CHECK(peer.repairs == 0);
  return 0;
}

class BadSnapshotPeer final : public mdd::MarketDataService::Service {
 public:
  bool always_bad = false;
  std::atomic<int> connections{0};
  std::atomic<int> resyncs{0};

  grpc::Status Stream(grpc::ServerContext*,
                      grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream) override {
    const int attempt = ++connections;
    uint64_t active_gen = 0;
    mdd::ClientMsg req;
    while (stream->Read(&req)) {
      if (req.has_subscribe()) {
        active_gen = req.subscribe().generation();
        if (always_bad || attempt == 1) {
          if (!stream->Write(Image(active_gen, 50)) || !stream->Write(Image(active_gen, 10))) break;
        } else {
          if (!stream->Write(Image(active_gen, 1))) break;
        }
      } else if (req.has_resync_request()) {
        ++resyncs;
        if ((always_bad || attempt == 1) && !stream->Write(Image(active_gen, 10))) break;
      }
    }
    return grpc::Status::OK;
  }
};

class ImmediateDisconnectPeer final : public mdd::MarketDataService::Service {
 public:
  std::atomic<int> connections{0};
  grpc::Status Stream(grpc::ServerContext*,
                      grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream) override {
    ++connections;
    mdd::ClientMsg req;
    (void)stream->Read(&req);
    return grpc::Status::OK;
  }
};

int ExerciseInvalidSnapshotLimitAndFastStop() {
  // 1. Recovery after single bad connection + UINT32_MAX no-overflow guard.
  BadSnapshotPeer peer;
  grpc::ServerBuilder builder;
  builder.RegisterService(&peer);
  auto server = builder.BuildAndStart();
  CHECK(server);

  mdd::client::ClientSessionOptions options;
  options.channel_override = server->InProcessChannel(grpc::ChannelArguments{});
  options.verbose = false;
  options.reconnect_delay_ms = 10;
  options.max_invalid_snapshot_retries = 2;

  std::atomic<int> limit_errors{0};
  std::atomic<uint64_t> last_seq{0};
  mdd::client::ClientSession client(options);
  mdd::client::ClientSessionCallbacks cb;
  cb.on_snapshot = [&](const mdd::Snapshot& s) { last_seq = s.snapshot_seq(); };
  cb.on_error = [&](const std::string& code) {
    if (code == "INVALID_SNAPSHOT_LIMIT") ++limit_errors;
  };
  client.SetCallbacks(std::move(cb));
  client.Subscribe("X", 5);
  client.Start();
  CHECK(Wait([&] { return peer.connections >= 2 && last_seq == 1; }));
  client.Stop();
  CHECK(limit_errors == 1);
  CHECK(peer.resyncs == 2);

  // 2. Callback-triggered Stop() inside on_error must not deadlock on thread::join.
  peer.always_bad = true;
  peer.connections = 0;
  peer.resyncs = 0;
  mdd::client::ClientSession callback_stop_client(options);
  std::atomic<int> cb_errors{0};
  mdd::client::ClientSessionCallbacks cb_stop;
  cb_stop.on_error = [&](const std::string& code) {
    if (code == "INVALID_SNAPSHOT_LIMIT") {
      ++cb_errors;
      callback_stop_client.Stop();
    }
  };
  callback_stop_client.SetCallbacks(std::move(cb_stop));
  callback_stop_client.Subscribe("X", 5);
  callback_stop_client.Start();
  CHECK(Wait([&] { return cb_errors == 1; }));
  callback_stop_client.Stop();
  CHECK(peer.connections == 1);

  // 3. Persistently broken peer trips PERSISTENT_INVALID_SNAPSHOT and halts reconnects.
  peer.connections = 0;
  peer.resyncs = 0;
  options.max_invalid_snapshot_reconnects = 2;
  std::atomic<int> persistent_errors{0};
  std::atomic<int> transient_limits{0};
  mdd::client::ClientSession persistent_client(options);
  mdd::client::ClientSessionCallbacks cb_persist;
  cb_persist.on_error = [&](const std::string& code) {
    if (code == "INVALID_SNAPSHOT_LIMIT") ++transient_limits;
    if (code == "PERSISTENT_INVALID_SNAPSHOT") ++persistent_errors;
  };
  persistent_client.SetCallbacks(std::move(cb_persist));
  persistent_client.Subscribe("X", 5);
  persistent_client.Start();
  CHECK(Wait([&] { return persistent_errors == 1; }));
  std::this_thread::sleep_for(50ms);
  persistent_client.Stop();
  CHECK(transient_limits == 1);
  CHECK(peer.connections == 2);
  CHECK(peer.resyncs == 4);
  server->Shutdown();

  // 4. Deterministic proof that Stop() interrupts reconnect_delay_ms after disconnect.
  ImmediateDisconnectPeer disconnect_peer;
  grpc::ServerBuilder disconnect_builder;
  disconnect_builder.RegisterService(&disconnect_peer);
  auto disconnect_server = disconnect_builder.BuildAndStart();
  CHECK(disconnect_server);

  mdd::client::ClientSessionOptions backoff_opts;
  backoff_opts.channel_override = disconnect_server->InProcessChannel(grpc::ChannelArguments{});
  backoff_opts.verbose = false;
  backoff_opts.reconnect_delay_ms = 5000;
  std::atomic<int> disconnects{0};
  mdd::client::ClientSession backoff_client(backoff_opts);
  mdd::client::ClientSessionCallbacks backoff_cb;
  backoff_cb.on_disconnected = [&] { ++disconnects; };
  backoff_client.SetCallbacks(std::move(backoff_cb));
  backoff_client.Start();
  CHECK(Wait([&] { return disconnects >= 1; }));
  // Waiting 50ms proves the loop stayed paused in the 5000ms reconnect backoff
  // (a tight retry would already have bumped connections > 1).
  std::this_thread::sleep_for(50ms);
  CHECK(disconnect_peer.connections == 1);
  const auto stop_begin = std::chrono::steady_clock::now();
  backoff_client.Stop();
  const auto stop_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                           std::chrono::steady_clock::now() - stop_begin)
                           .count();
  disconnect_server->Shutdown();
  CHECK(disconnect_peer.connections == 1);
  CHECK(stop_ms < 1000);

  // 5. Stop() interrupts artificial incremental_processing_delay_ms too.
  class OneDeltaPeer final : public mdd::MarketDataService::Service {
   public:
    grpc::Status Stream(grpc::ServerContext*,
                        grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream) override {
      mdd::ClientMsg req;
      while (stream->Read(&req)) {
        if (!req.has_subscribe()) continue;
        const auto gen = req.subscribe().generation();
        if (!stream->Write(Image(gen, 1))) break;
        mdd::ServerMsg inc;
        inc.set_generation(gen);
        auto* body = inc.mutable_incremental();
        body->set_instrument_id("X");
        body->set_prev_seq(1);
        body->set_seq(2);
        auto* u = body->add_updates();
        u->set_side(mdd::SIDE_BID);
        u->set_op(mdd::DELTA_OP_UPSERT);
        u->set_price(100);
        u->set_size(5);
        if (!stream->Write(inc)) break;
      }
      return grpc::Status::OK;
    }
  } delta_peer;
  grpc::ServerBuilder delta_builder;
  delta_builder.RegisterService(&delta_peer);
  auto delta_server = delta_builder.BuildAndStart();
  CHECK(delta_server);

  mdd::client::ClientSessionOptions delay_opts;
  delay_opts.channel_override = delta_server->InProcessChannel(grpc::ChannelArguments{});
  delay_opts.verbose = false;
  delay_opts.auto_reconnect = false;
  delay_opts.incremental_processing_delay_ms = 5000;
  std::atomic<bool> got_snap{false};
  mdd::client::ClientSession delay_client(delay_opts);
  mdd::client::ClientSessionCallbacks delay_cb;
  delay_cb.on_snapshot = [&](const mdd::Snapshot&) { got_snap = true; };
  delay_client.SetCallbacks(std::move(delay_cb));
  delay_client.Subscribe("X", 5);
  delay_client.Start();
  CHECK(Wait([&] { return got_snap.load(); }));
  std::this_thread::sleep_for(30ms);
  const auto delay_stop_begin = std::chrono::steady_clock::now();
  delay_client.Stop();
  const auto delay_stop_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - delay_stop_begin)
                                 .count();
  delta_server->Shutdown();
  CHECK(delay_stop_ms < 1000);

  // 6. UINT32_MAX retry budget saturates cleanly without unsigned wraparound.
  BadSnapshotPeer max_peer;
  max_peer.always_bad = true;
  grpc::ServerBuilder max_builder;
  max_builder.RegisterService(&max_peer);
  auto max_server = max_builder.BuildAndStart();
  CHECK(max_server);

  mdd::client::ClientSessionOptions max_opts;
  max_opts.channel_override = max_server->InProcessChannel(grpc::ChannelArguments{});
  max_opts.verbose = false;
  max_opts.max_invalid_snapshot_retries = std::numeric_limits<uint32_t>::max();
  std::atomic<int> max_limit_errors{0};
  mdd::client::ClientSession max_client(max_opts);
  mdd::client::ClientSessionCallbacks max_cb;
  max_cb.on_error = [&](const std::string& code) {
    if (code == "INVALID_SNAPSHOT_LIMIT" || code == "PERSISTENT_INVALID_SNAPSHOT") {
      ++max_limit_errors;
    }
  };
  max_client.SetCallbacks(std::move(max_cb));
  max_client.Subscribe("X", 5);
  max_client.Start();
  CHECK(Wait([&] { return max_peer.resyncs >= 5; }));
  max_client.Stop();
  max_server->Shutdown();
  CHECK(max_limit_errors == 0);

  // 7. Disconnecting before recovery finishes counts each unresolved connection once
  // toward max_invalid_snapshot_reconnects instead of bypassing the limit.
  class DisconnectBeforeRecoveryPeer final : public mdd::MarketDataService::Service {
   public:
    std::atomic<int> connections{0};
    std::atomic<int> resyncs{0};

    grpc::Status Stream(grpc::ServerContext*,
                        grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream) override {
      ++connections;
      uint64_t active_gen = 0;
      mdd::ClientMsg req;
      while (stream->Read(&req)) {
        if (req.has_subscribe()) {
          active_gen = req.subscribe().generation();
          if (!stream->Write(Image(active_gen, 50)) || !stream->Write(Image(active_gen, 10))) {
            break;
          }
        } else if (req.has_resync_request()) {
          ++resyncs;
          break;
        }
      }
      return grpc::Status::OK;
    }
  } disconnect_resync_peer;
  grpc::ServerBuilder disconnect_resync_builder;
  disconnect_resync_builder.RegisterService(&disconnect_resync_peer);
  auto disconnect_resync_server = disconnect_resync_builder.BuildAndStart();
  CHECK(disconnect_resync_server);

  mdd::client::ClientSessionOptions disconnect_resync_opts;
  disconnect_resync_opts.channel_override =
      disconnect_resync_server->InProcessChannel(grpc::ChannelArguments{});
  disconnect_resync_opts.verbose = false;
  disconnect_resync_opts.reconnect_delay_ms = 10;
  disconnect_resync_opts.max_invalid_snapshot_retries = 2;
  disconnect_resync_opts.max_invalid_snapshot_reconnects = 2;
  std::atomic<int> dr_persistent_errors{0};
  std::atomic<int> dr_transient_limits{0};
  mdd::client::ClientSession dr_client(disconnect_resync_opts);
  mdd::client::ClientSessionCallbacks dr_cb;
  dr_cb.on_error = [&](const std::string& code) {
    if (code == "INVALID_SNAPSHOT_LIMIT") ++dr_transient_limits;
    if (code == "PERSISTENT_INVALID_SNAPSHOT") ++dr_persistent_errors;
  };
  dr_client.SetCallbacks(std::move(dr_cb));
  dr_client.Subscribe("X", 5);
  dr_client.Start();
  CHECK(Wait([&] { return dr_persistent_errors == 1; }));
  std::this_thread::sleep_for(50ms);
  dr_client.Stop();
  disconnect_resync_server->Shutdown();
  CHECK(dr_transient_limits == 0);
  CHECK(disconnect_resync_peer.connections == 2);
  CHECK(disconnect_resync_peer.resyncs == 2);

  // 8. Crossing UINT32_MAX - 1 -> UINT32_MAX -> UINT32_MAX + 1 enforces the configured budget.
  BadSnapshotPeer boundary_peer;
  boundary_peer.always_bad = true;
  grpc::ServerBuilder boundary_builder;
  boundary_builder.RegisterService(&boundary_peer);
  auto boundary_server = boundary_builder.BuildAndStart();
  CHECK(boundary_server);

  mdd::client::ClientSessionOptions boundary_opts;
  boundary_opts.channel_override = boundary_server->InProcessChannel(grpc::ChannelArguments{});
  boundary_opts.verbose = false;
  boundary_opts.auto_reconnect = false;
  boundary_opts.max_invalid_snapshot_retries = std::numeric_limits<uint32_t>::max();
  boundary_opts.max_invalid_snapshot_reconnects = 2;
  std::atomic<int> boundary_limit_errors{0};
  mdd::client::ClientSession boundary_client(boundary_opts);
  mdd::client::ClientSessionCallbacks boundary_cb;
  boundary_cb.on_snapshot = [&](const mdd::Snapshot& s) {
    if (s.snapshot_seq() == 50) {
      mdd::client::ClientSessionTestPeer::SetInvalidSnapshotRetries(
          boundary_client, "X", static_cast<uint64_t>(std::numeric_limits<uint32_t>::max()) - 1ULL);
    }
  };
  boundary_cb.on_error = [&](const std::string& code) {
    if (code == "INVALID_SNAPSHOT_LIMIT") ++boundary_limit_errors;
  };
  boundary_client.SetCallbacks(std::move(boundary_cb));
  boundary_client.Subscribe("X", 5);
  boundary_client.Start();
  CHECK(Wait([&] { return boundary_limit_errors == 1; }));
  boundary_client.Stop();
  boundary_server->Shutdown();
  CHECK(boundary_peer.resyncs == 1);
  return 0;
}

// End the first RPC on a sub-threshold ACK. The second must also start
// at one, then deliver a cumulative receipt for the next two frames.
class ReceiptPeer final : public mdd::MarketDataService::Service {
 public:
  std::atomic<int> attempts{0}, acks{0}, errors{0};
  grpc::Status Stream(grpc::ServerContext*,
                      grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream) override {
    const auto attempt = ++attempts;
    mdd::ClientMsg req;
    uint64_t gen = 0, last = 0;
    auto send = [&](uint64_t id) {
      auto msg = Image(gen, id);
      msg.set_delivery_id(id);
      return stream->Write(msg);
    };
    while (stream->Read(&req)) {
      if (req.has_subscribe()) {
        gen = req.subscribe().generation();
        if (!send(1)) break;
      }
      if (!req.has_consumed_through()) continue;
      const auto id = req.consumed_through();
      if (id <= last || id > 3) ++errors;
      ++acks;
      last = id;
      if (attempt == 1) {
        if (id != 1) ++errors;
        break;
      }
      if (id == 1 && (!send(2) || !send(3))) break;
      if (id == 3) done = true;
    }
    return grpc::Status::OK;
  }
  std::atomic<bool> done{false};
};

int TestReceipts() {
  ReceiptPeer peer;
  grpc::ServerBuilder builder;
  builder.RegisterService(&peer);
  auto server = builder.BuildAndStart();
  CHECK(server);
  mdd::client::ClientSessionOptions options;
  options.verbose = false;
  options.max_inflight = 4;
  options.max_ack_delay_ms = 10;
  options.reconnect_delay_ms = 5;
  options.channel_override = server->InProcessChannel(grpc::ChannelArguments{});
  mdd::client::ClientSession session(options);
  session.Subscribe("X", 5);
  session.Start();
  const auto done = Wait([&] { return peer.done.load(); });
  session.Stop();
  server->Shutdown();
  CHECK(done && peer.attempts == 2 && !peer.errors && peer.acks >= 3 && peer.acks <= 4);
  CHECK(session.ReceiptsWritten() == static_cast<uint64_t>(peer.acks.load()));
  return 0;
}

class CorruptPeer final : public mdd::MarketDataService::Service {
 public:
  std::atomic<int> repairs{0};
  grpc::Status Stream(grpc::ServerContext*,
                      grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream) override {
    mdd::ClientMsg req;
    uint64_t gen = 0;
    while (stream->Read(&req)) {
      if (req.has_subscribe())
        gen = req.subscribe().generation();
      else if (req.has_resync_request() && req.resync_request().reason() == "CHECKSUM_MISMATCH")
        ++repairs;
      else
        continue;
      if (!stream->Write(Image(gen, 1))) break;
      mdd::ServerMsg bad;
      bad.set_generation(gen);
      auto* mark = bad.mutable_watermark();
      mark->set_instrument_id("X");
      mark->set_seq(1);
      mark->set_checksum_depth(1);
      mark->set_book_crc32c(42);
      if (!stream->Write(bad)) break;
    }
    return grpc::Status::OK;
  }
};

int TestCorruptPeer() {
  CorruptPeer peer;
  grpc::ServerBuilder builder;
  builder.RegisterService(&peer);
  auto server = builder.BuildAndStart();
  CHECK(server);
  mdd::client::ClientSessionOptions options;
  options.verbose = false;
  options.max_checksum_resyncs = 2;
  options.channel_override = server->InProcessChannel(grpc::ChannelArguments{});
  std::atomic<int> terminal{0};
  mdd::client::ClientSession session(options);
  mdd::client::ClientSessionCallbacks cb;
  cb.on_error = [&](const std::string& code) {
    if (code == "PERSISTENT_CHECKSUM_MISMATCH") ++terminal;
  };
  session.SetCallbacks(std::move(cb));
  session.Subscribe("X", 1);
  session.Start();
  const bool done = Wait([&] { return terminal == 1; });
  session.Stop();
  server->Shutdown();
  CHECK(done && peer.repairs == 2);
  return 0;
}
}  // namespace

int main() {
  if (TestReceipts() || TestCorruptPeer()) return 1;
  if (Exercise(false) != 0) return 1;
  if (Exercise(true) != 0) return 1;
  return ExerciseInvalidSnapshotLimitAndFastStop();
}
