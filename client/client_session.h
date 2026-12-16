#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>

#include "client/apply_engine.h"
#include "mdd.grpc.pb.h"

namespace mdd::client {

struct ClientSessionTestPeer;

struct ClientSessionOptions {
  std::string target = "localhost:50051";
  bool auto_reconnect = true;
  uint32_t reconnect_delay_ms = 1000;
  uint32_t max_inflight = 0;
  uint32_t read_timeout_ms = 0;  // opt in to stream-wide idle detection
  uint32_t max_invalid_snapshot_retries = 3;
  uint32_t max_invalid_snapshot_reconnects = 3;  // 0 disables cross-connection limit
  uint32_t schema_version = 1;
  std::string client_build_id = "mdd_client_1.0";
  std::shared_ptr<grpc::Channel> channel_override;
  uint32_t incremental_processing_delay_ms = 0;
  bool verbose = true;
};

// Callbacks are invoked from the session's read thread without
// synchronization; install them via SetCallbacks before Start().
struct ClientSessionCallbacks {
  std::function<void(uint64_t)> on_incremental_latency_ns;
  std::function<void(uint64_t)> on_snapshot_latency_ns;
  std::function<void()> on_incremental;
  std::function<void(const mdd::Incremental&)> on_incremental_msg;
  std::function<void(const mdd::Snapshot&)> on_snapshot;
  std::function<void(const std::string&)> on_resync_requested;
  std::function<void(const std::string&)> on_error;
  std::function<void()> on_connected;
  std::function<void()> on_disconnected;
};

class ClientSession {
 public:
  explicit ClientSession(ClientSessionOptions options);
  ~ClientSession();

  void Start();
  void Stop();

  void Subscribe(const std::string& instrument_id, uint32_t depth, uint64_t subscription_id = 0);
  void Unsubscribe(const std::string& instrument_id);
  void Ping();

  // Must be called before Start(); callbacks run on the read thread.
  void SetCallbacks(ClientSessionCallbacks callbacks);

  std::optional<InstrumentState> GetInstrumentState(const std::string& instrument_id) const;

 private:
  friend struct ClientSessionTestPeer;

  struct DesiredSubscription {
    uint32_t depth = 0;
    uint64_t subscription_id = 0;
    uint64_t generation = 0;
    uint64_t invalid_snapshot_retries = 0;
    uint64_t invalid_snapshot_failures = 0;
    bool unresolved_invalid_snapshot = false;
    bool invalid_snapshot_failure_counted = false;
  };

  void RecordDisconnectInvalidSnapshotFailures();

  void Run();
  bool WaitInterruptible(uint32_t delay_ms);
  void Enqueue(const mdd::ClientMsg& msg);
  bool WriteInitialHandshake(grpc::ClientReaderWriter<mdd::ClientMsg, mdd::ServerMsg>* stream);
  bool WriteCurrentSubscriptions(grpc::ClientReaderWriter<mdd::ClientMsg, mdd::ServerMsg>* stream);

  void WriterLoop(grpc::ClientReaderWriter<mdd::ClientMsg, mdd::ServerMsg>* stream,
                  std::atomic<bool>* stream_active);
  void HandleServerMessage(const mdd::ServerMsg& msg);

  void RequestResync(const std::string& instrument_id, const std::string& reason,
                     uint64_t last_seq_seen, uint64_t generation, bool retry = false);

  ClientSessionOptions options_;
  std::shared_ptr<grpc::Channel> channel_;
  std::unique_ptr<mdd::MarketDataService::Stub> stub_;

  ClientSessionCallbacks callbacks_;  // written before Start(), read-only after

  std::atomic<bool> stop_{false};
  std::atomic<bool> started_{false};
  std::atomic<bool> stream_connected_{false};
  std::atomic<std::thread::id> run_thread_id_{};
  std::mutex stop_mu_;
  std::condition_variable stop_cv_;
  std::mutex join_mu_;
  std::thread run_thread_;

  mutable std::mutex queue_mu_;
  std::condition_variable queue_cv_;
  std::deque<mdd::ClientMsg> outbound_queue_;

  mutable std::mutex stream_ctx_mu_;
  grpc::ClientContext* active_context_ = nullptr;

  mutable std::mutex desired_mu_;
  std::unordered_map<std::string, DesiredSubscription> desired_subscriptions_;
  uint64_t subscription_counter_ = 1;

  ApplyEngine apply_engine_;
};

}  // namespace mdd::client
