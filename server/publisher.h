#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "mdd.grpc.pb.h"
#include "server/subscription_manager.h"

namespace mdd::server {

// Optional benchmark counters. Count only successful server stream writes.
struct PayloadCounters {
  std::atomic<uint64_t> snapshots{0};
  std::atomic<uint64_t> other{0};
};

class ClientConnection {
 public:
  ClientConnection(const std::string& client_id,
                   grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream,
                   size_t per_instrument_queue_limit);

  const std::string& ClientId() const;

  // A watermark never displaces data or consumes an incremental slot.
  using Checkpoint = std::function<const mdd::Watermark*()>;
  bool Enqueue(const std::string& instrument_id, const mdd::ServerMsg& msg,
               const Checkpoint& checkpoint = {});
  void EnableConflation();
  struct Progress {
    uint64_t pending = 0;
    bool full = false;
    uint64_t writing_since_ns = 0;
  };
  Progress Inspect(const std::string& id) const;
  std::string QueueMetrics() const;

  // Replaces everything pending for the instrument with the given message
  // (reset-snapshot semantics: queued incrementals are stale once a newer
  // snapshot supersedes them).
  bool EnqueueReset(const std::string& instrument_id, const mdd::ServerMsg& msg);

  void SetWindow(uint32_t limit);
  bool Acknowledge(uint64_t through);
  void Close();
  bool IsClosed() const;

  // Blocks until a message is available; returns false once closed and
  // drained, or when closed with no remaining delivery credit.
  bool PopNext(mdd::ServerMsg* msg);
  uint64_t TotalPending() const;

  void WriteLoop(PayloadCounters* counters = nullptr);

 private:
  uint64_t TotalPendingLocked() const;

  const std::string client_id_;
  grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream_;
  const size_t per_instrument_queue_limit_;

  mutable std::mutex mu_;
  std::condition_variable cv_;
  bool closed_ = false;
  bool conflate_ = false;
  std::atomic<uint64_t> writing_since_{0};
  uint32_t window_ = 0;
  uint64_t sent_ = 0;
  uint64_t consumed_ = 0;

  struct Pending {
    uint64_t generation = 0;
    size_t budget = 0;
    uint64_t tail_seq = 0;
    std::deque<mdd::ServerMsg> messages;
  };
  std::unordered_map<std::string, Pending> queues_;
  std::deque<std::string> ready_;
};

class Publisher {
 public:
  using SnapshotProvider =
      std::function<mdd::Snapshot(const std::string&, bool, const std::string&)>;

  explicit Publisher(SubscriptionManager* subscriptions);
  ~Publisher();

  std::shared_ptr<ClientConnection> RegisterClient(
      const std::string& client_id,
      grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream,
      size_t per_instrument_queue_limit);

  void UnregisterClient(const std::string& client_id);

  void SetSnapshotProvider(SnapshotProvider provider);

  bool SendControl(const std::string& client_id, const mdd::ServerMsg& msg);
  bool SendSnapshotToClient(const std::string& client_id, const mdd::Snapshot& snapshot,
                            uint64_t generation = 0);
  bool SendErrorToClient(const std::string& client_id, const std::string& instrument_id,
                         const std::string& code, const std::string& message);

  void PublishWatermark(const mdd::Watermark& watermark);
  void SetCheckpointProvider(std::function<mdd::Watermark(const std::string&)> provider) {
    checkpoint_ = std::move(provider);
  }
  ClientConnection::Progress Inspect(const std::string& client, const std::string& id) const;
  std::string FlowMetrics() const;
  void PublishIncremental(const mdd::Incremental& incremental);
  void PublishSnapshotToSubscribers(const std::string& instrument_id,
                                    const mdd::Snapshot& snapshot);

 private:
  std::shared_ptr<ClientConnection> GetClient(const std::string& client_id) const;

  SubscriptionManager* subscriptions_;
  mutable std::mutex mu_;
  std::unordered_map<std::string, std::shared_ptr<ClientConnection>> clients_;
  SnapshotProvider snapshot_provider_;
  std::function<mdd::Watermark(const std::string&)> checkpoint_;
};

}  // namespace mdd::server
