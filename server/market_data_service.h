#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common/progress.h"
#include "common/recording.h"
#include "mdd.grpc.pb.h"
#include "server/instrument_config.h"
#include "server/publisher.h"
#include "server/simulator.h"
#include "server/subscription_manager.h"

namespace mdd::server {

struct ServiceOptions {
  std::string server_build_id = "mdd_server_1.0";
  size_t queue_limit_per_instrument = 256;
  uint32_t drop_every_n = 0;
  std::string record_path;
  bool measure_payload = false;
  // Called on each producer thread before simulated loss or queue replacement.
  std::function<void(const mdd::Incremental&)> on_generated;
};

class MarketDataServiceImpl final : public mdd::MarketDataService::Service {
 public:
  MarketDataServiceImpl(RuntimeConfig runtime_config, uint64_t seed, ServiceOptions options);
  ~MarketDataServiceImpl() override;

  void StartSimulation();
  bool StopSimulation();
  std::string ProgressMetrics() const;
  common::Progress Inspect(const std::string& client, const std::string& id, uint64_t last_rx,
                           uint64_t callback_since) const;
  const PayloadCounters& Payload() const { return payload_; }
  uint64_t CurrentSeq(const std::string& id) const { return simulator_.CurrentSeq(id); }

  grpc::Status Stream(grpc::ServerContext* context,
                      grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream) override;

 private:
  void RunInstrumentLoop(const InstrumentRuntimeConfig& cfg);
  void HandleSubscribe(const std::string& client_id, const mdd::Subscribe& subscribe);
  void HandleUnsubscribe(const std::string& client_id, const mdd::Unsubscribe& unsubscribe);
  void HandleResync(const std::string& client_id, const mdd::ResyncRequest& resync_request);
  void HandlePing(const std::string& client_id, const mdd::Ping& ping);

  RuntimeConfig runtime_config_;
  ServiceOptions options_;
  PayloadCounters payload_;

  Simulator simulator_;
  SubscriptionManager subscriptions_;
  Publisher publisher_;
  common::Recorder recorder_;

  // Serializes snapshot delivery against incremental fan-out per instrument.
  // Without it a subscribe/resync snapshot built at seq S can race a
  // concurrently generated incremental S+1: the reset enqueue wipes it from
  // the queue and the client immediately gap-detects at S+2.
  std::unordered_map<std::string, std::mutex> publish_mu_;

  std::unordered_map<std::string, std::atomic<uint64_t>> last_tick_;
  std::atomic<bool> running_{false};
  std::vector<std::thread> simulator_threads_;
  std::atomic<uint64_t> client_counter_{0};
};

}  // namespace mdd::server
