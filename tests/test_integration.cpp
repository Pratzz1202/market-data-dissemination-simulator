#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <fstream>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>

#include "client/client_session.h"
#include "common/logging.h"
#include "common/metrics.h"
#include "server/market_data_service.h"
#include "tests/test_util.h"
#include "tools/remote_progress.h"

namespace {

bool WaitUntil(const std::function<bool()>& predicate, std::chrono::milliseconds timeout,
               std::chrono::milliseconds step = std::chrono::milliseconds(20)) {
  const auto start = std::chrono::steady_clock::now();
  while (std::chrono::steady_clock::now() - start < timeout) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(step);
  }
  return predicate();
}

mdd::server::RuntimeConfig BuildConfig(uint32_t updates_per_sec) {
  mdd::server::RuntimeConfig config;
  config.default_updates_per_sec = updates_per_sec;
  config.reset_probability_ppm = 0;
  config.allow_crossed_books = false;

  mdd::server::InstrumentRuntimeConfig instrument;
  instrument.instrument_id = "BTC-USD";
  instrument.symbol = "BTCUSD";
  instrument.publish_depth = 10;
  instrument.tick_size = 1;
  instrument.base_price = 10000;
  instrument.levels_per_side = 30;
  instrument.updates_per_sec = updates_per_sec;
  instrument.volatility = 0.05;
  config.instruments.push_back(instrument);
  return config;
}

class InProcessServerHarness {
 public:
  InProcessServerHarness(const mdd::server::RuntimeConfig& config, uint64_t seed,
                         const mdd::server::ServiceOptions& options) {
    service_ = std::make_unique<mdd::server::MarketDataServiceImpl>(config, seed, options);

    grpc::ServerBuilder builder;
    builder.RegisterService(service_.get());
    server_ = builder.BuildAndStart();
    if (!server_) {
      throw std::runtime_error("failed to start in-process server");
    }

    service_->StartSimulation();

    grpc::ChannelArguments args;
    channel_ = server_->InProcessChannel(args);
    if (!channel_) {
      throw std::runtime_error("failed to create in-process channel");
    }
  }

  ~InProcessServerHarness() {
    if (service_ != nullptr) {
      service_->StopSimulation();
    }
    if (server_ != nullptr) {
      server_->Shutdown();
    }
  }

  mdd::server::MarketDataServiceImpl& Service() { return *service_; }

  std::shared_ptr<grpc::Channel> Channel() const { return channel_; }

 private:
  std::unique_ptr<mdd::server::MarketDataServiceImpl> service_;
  std::unique_ptr<grpc::Server> server_;
  std::shared_ptr<grpc::Channel> channel_;
};

std::unique_ptr<mdd::client::ClientSession> MakeClient(
    const std::shared_ptr<grpc::Channel>& channel, bool verbose, uint32_t processing_delay_ms = 0) {
  mdd::client::ClientSessionOptions options;
  options.target = "inprocess";
  options.auto_reconnect = false;
  options.reconnect_delay_ms = 100;
  options.verbose = verbose;
  options.channel_override = channel;
  options.incremental_processing_delay_ms = processing_delay_ms;
  return std::make_unique<mdd::client::ClientSession>(options);
}

int CheckBook(const mdd::Snapshot& server_snapshot, const mdd::client::InstrumentState& state) {
  CHECK(state.has_seq);
  CHECK(state.last_seq == server_snapshot.snapshot_seq());
  const size_t probe_depth = static_cast<size_t>(server_snapshot.bids_size()) +
                             static_cast<size_t>(server_snapshot.asks_size()) + 16;
  const auto client_bids = state.book.TopBids(probe_depth);
  const auto client_asks = state.book.TopAsks(probe_depth);

  CHECK(static_cast<int>(client_bids.size()) == server_snapshot.bids_size());
  CHECK(static_cast<int>(client_asks.size()) == server_snapshot.asks_size());
  for (int i = 0; i < server_snapshot.bids_size(); ++i) {
    CHECK(client_bids[static_cast<size_t>(i)].price == server_snapshot.bids(i).price());
    CHECK(client_bids[static_cast<size_t>(i)].size == server_snapshot.bids(i).size());
  }
  for (int i = 0; i < server_snapshot.asks_size(); ++i) {
    CHECK(client_asks[static_cast<size_t>(i)].price == server_snapshot.asks(i).price());
    CHECK(client_asks[static_cast<size_t>(i)].size == server_snapshot.asks(i).size());
  }
  return 0;
}

int TestSubscribeSnapshotIncrementalOverGrpc() {
  mdd::server::ServiceOptions service_options;
  InProcessServerHarness harness(BuildConfig(1200), 42, service_options);

  auto client = MakeClient(harness.Channel(), false);

  std::atomic<uint64_t> applied{0};
  std::atomic<uint64_t> errors{0};
  mdd::client::ClientSessionCallbacks callbacks;
  callbacks.on_incremental = [&] { applied.fetch_add(1); };
  callbacks.on_error = [&](const std::string&) { errors.fetch_add(1); };
  client->SetCallbacks(std::move(callbacks));

  client->Start();
  client->Subscribe("BTC-USD", 10);

  const bool ok = WaitUntil(
      [&] {
        const auto state = client->GetInstrumentState("BTC-USD");
        return state.has_value() && state->has_seq && state->last_seq >= 25 && applied.load() >= 10;
      },
      std::chrono::milliseconds(4000));

  const auto state = client->GetInstrumentState("BTC-USD");
  client->Stop();

  CHECK(ok);
  CHECK(errors.load() == 0);
  CHECK(state.has_value() && state->has_seq);
  CHECK(state->book.Validate());
  CHECK(!client->GetInstrumentState("BTC-USD")->has_seq);

  return 0;
}

int TestGapInjectionAndResyncOverGrpc() {
  mdd::server::ServiceOptions service_options;
  service_options.drop_every_n = 5;
  InProcessServerHarness harness(BuildConfig(1200), 99, service_options);

  mdd::client::ClientSessionOptions options;
  options.channel_override = harness.Channel();
  options.max_inflight = 1;
  options.auto_reconnect = false;
  options.verbose = false;
  auto client = std::make_unique<mdd::client::ClientSession>(options);

  std::atomic<uint64_t> resyncs{0};
  mdd::client::ClientSessionCallbacks callbacks;
  // Replay the same source without drops. The receive thread checks both
  // sides at each recovery and again after the first contiguous delta.
  mdd::server::Simulator reference(BuildConfig(1200), 99);
  uint64_t reset_seq = 0;
  std::atomic<int> resumed{0};
  int mismatches = 0;
  const auto compare = [&](uint64_t sequence) {
    while (reference.CurrentSeq("BTC-USD") < sequence) reference.GenerateIncremental("BTC-USD");
    const auto expected = reference.BuildSnapshot("BTC-USD", 0, false, "REFERENCE");
    const auto state = client->GetInstrumentState("BTC-USD");
    if (!state || CheckBook(expected, *state)) ++mismatches;
  };
  callbacks.on_resync_requested = [&](const std::string&) { resyncs.fetch_add(1); };
  callbacks.on_snapshot = [&](const mdd::Snapshot& s) {
    if (!s.is_reset()) return;
    reset_seq = s.snapshot_seq();
    compare(reset_seq);
  };
  callbacks.on_incremental_msg = [&](const mdd::Incremental& inc) {
    if (reset_seq && inc.prev_seq() == reset_seq) {
      compare(inc.seq());
      ++resumed;
      reset_seq = 0;
    }
  };
  client->SetCallbacks(std::move(callbacks));

  client->Start();
  client->Subscribe("BTC-USD", 10);

  const bool ok = WaitUntil([&] { return resumed.load() >= 5; }, std::chrono::milliseconds(5000));

  client->Stop();

  CHECK(ok);
  CHECK(resyncs.load() >= 5);
  CHECK(mismatches == 0);

  return 0;
}

int TestNoIncrementalsReachClient() {
  mdd::server::ServiceOptions options;
  options.drop_every_n = 1;
  InProcessServerHarness harness(BuildConfig(100), 123, options);
  auto client = MakeClient(harness.Channel(), false);
  std::atomic<uint64_t> initial{0}, recovered{0}, delivered{0};
  mdd::client::ClientSessionCallbacks callbacks;
  callbacks.on_snapshot = [&](const mdd::Snapshot& snapshot) {
    if (snapshot.is_reset()) {
      recovered.store(snapshot.snapshot_seq());
    } else {
      initial.store(snapshot.snapshot_seq());
    }
  };
  callbacks.on_incremental = [&] { delivered.fetch_add(1); };
  client->SetCallbacks(std::move(callbacks));
  client->Start();
  client->Subscribe("BTC-USD", 10);
  const bool advanced =
      WaitUntil([&] { return recovered.load() > initial.load(); }, std::chrono::milliseconds(2500));
  client->Stop();
  CHECK(advanced);
  CHECK(delivered.load() == 0);
  return 0;
}

int TestBackpressureDropAndResetOverGrpc() {
  mdd::server::ServiceOptions service_options;
  service_options.queue_limit_per_instrument = 4;
  InProcessServerHarness harness(BuildConfig(4000), 123, service_options);

  auto client = MakeClient(harness.Channel(), false, 5);

  const uint64_t drops_before = mdd::common::GlobalMetrics().Snapshot().total_drops;
  std::atomic<uint64_t> reset_snapshots{0};

  mdd::client::ClientSessionCallbacks callbacks;
  callbacks.on_snapshot = [&](const mdd::Snapshot& snapshot) {
    if (snapshot.is_reset() &&
        snapshot.reason().find("BACKPRESSURE_RECOVERY") != std::string::npos) {
      reset_snapshots.fetch_add(1);
    }
  };
  client->SetCallbacks(std::move(callbacks));

  client->Start();
  client->Subscribe("BTC-USD", 10);

  const bool ok =
      WaitUntil([&] { return reset_snapshots.load() > 0; }, std::chrono::milliseconds(6000));

  const uint64_t drops_after = mdd::common::GlobalMetrics().Snapshot().total_drops;

  client->Stop();

  CHECK(ok);
  CHECK(drops_after > drops_before);

  return 0;
}

int TestFanoutConsistencyOverGrpc() {
  mdd::server::ServiceOptions service_options;
  InProcessServerHarness harness(BuildConfig(1000), 777, service_options);

  auto c1 = MakeClient(harness.Channel(), false);
  auto c2 = MakeClient(harness.Channel(), false);

  std::mutex seq_mu_1;
  std::mutex seq_mu_2;
  std::vector<uint64_t> seqs_1;
  std::vector<uint64_t> seqs_2;

  mdd::client::ClientSessionCallbacks cb1;
  cb1.on_incremental_msg = [&](const mdd::Incremental& incremental) {
    std::lock_guard<std::mutex> lock(seq_mu_1);
    seqs_1.push_back(incremental.seq());
  };
  c1->SetCallbacks(std::move(cb1));

  mdd::client::ClientSessionCallbacks cb2;
  cb2.on_incremental_msg = [&](const mdd::Incremental& incremental) {
    std::lock_guard<std::mutex> lock(seq_mu_2);
    seqs_2.push_back(incremental.seq());
  };
  c2->SetCallbacks(std::move(cb2));

  c1->Start();
  c2->Start();
  c1->Subscribe("BTC-USD", 10);
  c2->Subscribe("BTC-USD", 10);

  const bool enough_messages = WaitUntil(
      [&] {
        std::lock_guard<std::mutex> lock1(seq_mu_1);
        std::lock_guard<std::mutex> lock2(seq_mu_2);
        return seqs_1.size() >= 80 && seqs_2.size() >= 80;
      },
      std::chrono::milliseconds(5000));

  c1->Stop();
  c2->Stop();

  CHECK(enough_messages);

  std::vector<uint64_t> left;
  std::vector<uint64_t> right;
  {
    std::lock_guard<std::mutex> lock(seq_mu_1);
    left = seqs_1;
  }
  {
    std::lock_guard<std::mutex> lock(seq_mu_2);
    right = seqs_2;
  }

  std::vector<uint64_t> common;
  common.reserve(std::min(left.size(), right.size()));

  size_t i = 0, j = 0;
  while (i < left.size() && j < right.size()) {
    if (left[i] == right[j]) {
      common.push_back(left[i]);
      ++i;
      ++j;
    } else if (left[i] < right[j]) {
      ++i;
    } else {
      ++j;
    }
  }

  CHECK(common.size() >= 80);

  // Verify the common stream is strictly increasing and contiguous (no drops expected here).
  for (size_t k = 1; k < 80; ++k) {
    CHECK(common[k] > common[k - 1]);
    CHECK(common[k] == common[k - 1] + 1);
  }

  // Also sanity check each client's own stream is strictly increasing.
  for (size_t k = 1; k < left.size(); ++k) CHECK(left[k] > left[k - 1]);
  for (size_t k = 1; k < right.size(); ++k) CHECK(right[k] > right[k - 1]);

  return 0;
}

// Drives Simulator and ApplyEngine directly (no gRPC) so the comparison is
// deterministic: after applying every incremental on top of the initial
// snapshot, the client book must be byte-identical to the server book. This
// is the regression test for depth-truncated snapshots, which kept sequence
// numbers valid while the books silently diverged.
int TestClientBookMatchesServerBook() {
  const auto config = BuildConfig(1000);
  mdd::server::Simulator simulator(config, 4242);

  mdd::client::ApplyEngine engine;
  engine.SetSubscribed("BTC-USD", 10);
  engine.OnSnapshot(simulator.BuildSnapshot("BTC-USD", 0, false, "TEST_BASELINE"));

  for (int i = 0; i < 2000; ++i) {
    const auto incremental = simulator.GenerateIncremental("BTC-USD");
    const auto result = engine.OnIncremental(incremental);
    CHECK(result.decision == mdd::client::ApplyDecision::kApplied);
  }

  const auto server_snapshot = simulator.BuildSnapshot("BTC-USD", 0, false, "TEST_FINAL");
  const auto state = engine.GetState("BTC-USD");
  CHECK(state.has_value());

  return CheckBook(server_snapshot, state.value());
}

int TestResyncWithoutSubscription() {
  InProcessServerHarness harness(BuildConfig(100), 42, {});
  auto stub = mdd::MarketDataService::NewStub(harness.Channel());
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
  auto stream = stub->Stream(&context);
  mdd::ClientMsg request;
  request.mutable_resync_request()->set_instrument_id("BTC-USD");
  CHECK(stream->Write(request));
  CHECK(stream->WritesDone());
  mdd::ServerMsg reply;
  bool refused = false;
  while (stream->Read(&reply)) {
    CHECK(!reply.has_snapshot());
    if (reply.has_error() && reply.error().code() == "NOT_SUBSCRIBED") refused = true;
  }
  CHECK(stream->Finish().ok());
  CHECK(refused);
  return 0;
}

int TestProgress() {
  using namespace std::chrono_literals;
  auto cfg = BuildConfig(200);
  auto idle = cfg.instruments.front();
  idle.instrument_id = "IDLE";
  idle.updates_per_sec = 0;
  idle.checksum_depth = 10;
  idle.checksum_every_n = 10;
  cfg.instruments.push_back(idle);
  std::atomic<bool> sleep_next{false}, inside{false};
  mdd::server::ServiceOptions options;
  options.on_generated = [&](const mdd::Incremental&) {
    if (sleep_next.exchange(false)) {
      inside = true;
      std::this_thread::sleep_for(800ms);
      inside = false;
    }
  };
  InProcessServerHarness harness(cfg, 42, options);
  mdd::client::ClientSessionOptions opts;
  opts.channel_override = harness.Channel();
  opts.verbose = false;
  opts.max_inflight = 4;
  std::atomic<bool> pause_callback{false};
  mdd::client::ClientSession client(opts);
  mdd::client::ClientSessionCallbacks cb;
  cb.on_incremental = [&] {
    if (pause_callback.exchange(false)) std::this_thread::sleep_for(800ms);
  };
  client.SetCallbacks(std::move(cb));
  client.Subscribe("BTC-USD", 10);
  client.Subscribe("IDLE", 10);
  client.Start();
  auto diagnose = [&](const std::string& id) {
    auto p = client.Progress(id);
    return harness.Service()
        .Inspect(p.client_id, id, p.last_rx_ns, p.callback_since_ns)
        .Diagnose(450'000'000);
  };
  CHECK(
      WaitUntil([&] { return diagnose("IDLE") == "IDLE" && diagnose("BTC-USD") == "ACTIVE"; }, 2s));
  auto from_scrape = [&](const std::string& id) {
    const auto reader = client.Progress(id);
    const mdd::bench::RemoteProgress remote(harness.Service().ProgressMetrics());
    return remote.Inspect(reader.client_id, id, reader.last_rx_ns, reader.callback_since_ns)
        .Diagnose(450'000'000);
  };
  CHECK(from_scrape("IDLE") == "IDLE");
  CHECK(from_scrape("BTC-USD") == "ACTIVE");
  CHECK(mdd::bench::RemoteProgress("").Inspect("client-1", "IDLE", 1, 0).Diagnose(450'000'000) ==
        "UNKNOWN");
  const auto t = client.Progress("IDLE").last_rx_ns;
  CHECK(WaitUntil([&] { return client.Progress("IDLE").last_rx_ns > t; }, 2s));
  CHECK(client.GetInstrumentState("IDLE")->last_seq == 0);
  sleep_next = true;
  CHECK(WaitUntil([&] { return inside && diagnose("BTC-USD") == "INSTRUMENT_STALL"; }, 2s));
  CHECK(diagnose("IDLE") == "IDLE");
  CHECK(from_scrape("BTC-USD") == "INSTRUMENT_STALL");
  CHECK(WaitUntil([&] { return !inside && diagnose("BTC-USD") == "ACTIVE"; }, 2s));
  pause_callback = true;
  CHECK(WaitUntil([&] { return diagnose("BTC-USD") == "CLIENT_CALLBACK_BLOCKED"; }, 2s));
  CHECK(from_scrape("BTC-USD") == "CLIENT_CALLBACK_BLOCKED");
  client.Stop();
  opts.max_inflight = 1;
  opts.incremental_processing_delay_ms = 1000;
  mdd::client::ClientSession slow(opts);
  slow.Subscribe("BTC-USD", 10);
  slow.Start();
  CHECK(WaitUntil(
      [&] {
        auto p = slow.Progress("BTC-USD");
        return harness.Service()
                   .Inspect(p.client_id, "BTC-USD", p.last_rx_ns, p.callback_since_ns)
                   .Diagnose(450'000'000) == "DOWNSTREAM_CONGESTION";
      },
      3s));
  auto p = slow.Progress("BTC-USD");
  const mdd::bench::RemoteProgress remote(harness.Service().ProgressMetrics());
  CHECK(remote.Inspect(p.client_id, "BTC-USD", p.last_rx_ns, p.callback_since_ns)
            .Diagnose(450'000'000) == "DOWNSTREAM_CONGESTION");
  slow.Stop();
  CHECK(harness.Service().ProgressMetrics().find("mdd_instrument_loop_stall_seconds") !=
        std::string::npos);
  return 0;
}

int TestConflatedFeed() {
  using namespace std::chrono_literals;
  auto cfg = BuildConfig(1000);
  auto& inst = cfg.instruments.front();
  inst.checksum_every_n = 3;
  inst.checksum_depth = UINT32_MAX;
  mdd::server::ServiceOptions options;
  options.queue_limit_per_instrument = 3;
  InProcessServerHarness harness(cfg, 42, options);
  mdd::client::ClientSessionOptions opts;
  opts.channel_override = harness.Channel();
  opts.verbose = false;
  opts.max_inflight = 4;
  opts.max_ack_delay_ms = 5;
  opts.incremental_processing_delay_ms = 5;
  opts.conflate = true;
  std::atomic<int> batches{0}, errors{0}, repairs{0}, timed{0};
  mdd::client::ClientSession client(opts);
  mdd::client::ClientSessionCallbacks cb;
  cb.on_error = [&](const auto&) { ++errors; };
  cb.on_resync_requested = [&](const auto&) { ++repairs; };
  cb.on_incremental_msg = [&](const mdd::Incremental& inc) {
    if (inc.conflated() && inc.has_book_crc32c()) ++batches;
  };
  cb.on_timing = [&](const mdd::client::Timing& t) {
    if (!t.snapshot && t.intended_ns && t.intended_ns <= t.server_ns &&
        t.server_ns <= t.applied_ns && t.applied_ns <= t.completed_ns)
      ++timed;
  };
  client.SetCallbacks(std::move(cb));
  client.Subscribe("BTC-USD", 10);
  client.Start();
  const bool ready = WaitUntil([&] { return batches >= 5; }, 5s);
  client.Stop();
  CHECK(ready && timed >= batches && !errors && !repairs);
  return 0;
}
}  // namespace

int main() {
  if (TestResyncWithoutSubscription() != 0) return 1;
  std::ofstream null_log("/dev/null");
  mdd::common::Logger::Instance().SetOutput(&null_log);

  if (TestProgress() || TestConflatedFeed()) return 1;
  if (TestClientBookMatchesServerBook() != 0) return 1;
  if (TestSubscribeSnapshotIncrementalOverGrpc() != 0) return 1;
  if (TestNoIncrementalsReachClient() != 0) return 1;
  if (TestGapInjectionAndResyncOverGrpc() != 0) return 1;
  if (TestBackpressureDropAndResetOverGrpc() != 0) return 1;
  if (TestFanoutConsistencyOverGrpc() != 0) return 1;

  std::cout << "test_integration passed\n";
  return 0;
}
