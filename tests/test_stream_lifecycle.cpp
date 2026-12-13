#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>

#include "client/client_session.h"
#include "tests/test_util.h"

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
}  // namespace

int main() {
  if (Exercise(false) != 0) return 1;
  return Exercise(true);
}
