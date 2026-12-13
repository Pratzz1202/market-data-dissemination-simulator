#include "server/publisher.h"

#include <algorithm>
#include <optional>
#include <stdexcept>
#include <utility>

#include "common/logging.h"
#include "common/metrics.h"

namespace mdd::server {

namespace {
constexpr const char* kControlChannel = "__control__";
}

ClientConnection::ClientConnection(const std::string& client_id,
                                   grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream,
                                   size_t per_instrument_queue_limit)
    : client_id_(client_id),
      stream_(stream),
      per_instrument_queue_limit_(per_instrument_queue_limit) {}

const std::string& ClientConnection::ClientId() const { return client_id_; }

bool ClientConnection::Enqueue(const std::string& instrument_id, const mdd::ServerMsg& msg) {
  std::lock_guard<std::mutex> lock(mu_);
  if (closed_) return false;

  auto& queue = queues_[instrument_id].messages;
  if (msg.has_watermark() && !queue.empty()) return true;
  if (msg.has_incremental()) {
    if (!queue.empty() && queue.back().has_watermark()) {
      queue.back() = msg;
      return true;
    }
    if (queue.size() >= per_instrument_queue_limit_) return false;
  }

  if (instrument_id == kControlChannel) {
    constexpr size_t max_controls = 256;
    if (queue.size() >= max_controls) {
      closed_ = true;
      cv_.notify_all();
      return false;
    }
    if (msg.has_unsubscribed() && msg.unsubscribed().instrument_id() != kControlChannel) {
      const auto& id = msg.unsubscribed().instrument_id();
      queues_.erase(id);
      std::erase(ready_, id);
    }
  }
  if (queue.empty()) ready_.push_back(instrument_id);
  queue.push_back(msg);
  cv_.notify_one();
  return true;
}

bool ClientConnection::EnqueueReset(const std::string& instrument_id, const mdd::ServerMsg& msg) {
  std::lock_guard<std::mutex> lock(mu_);
  if (closed_) return false;
  auto& pending = queues_[instrument_id];
  if (msg.generation() != 0) pending.generation = msg.generation();
  auto& queue = pending.messages;
  if (queue.empty()) ready_.push_back(instrument_id);
  const auto replaced = std::count_if(queue.begin(), queue.end(),
                                      [](const auto& item) { return item.has_incremental(); });
  if (replaced > 0) common::GlobalMetrics().IncrementSuperseded(replaced);
  queue.clear();
  queue.push_back(msg);
  cv_.notify_one();
  return true;
}

void ClientConnection::SetWindow(uint32_t limit) {
  std::lock_guard<std::mutex> lock(mu_);
  window_ = limit;
}

bool ClientConnection::Acknowledge(uint64_t through) {
  std::lock_guard<std::mutex> lock(mu_);
  if (!window_ || through <= consumed_ || through > sent_) return false;
  consumed_ = through;
  cv_.notify_one();
  return true;
}

void ClientConnection::Close() {
  std::lock_guard<std::mutex> lock(mu_);
  closed_ = true;
  cv_.notify_all();
}

bool ClientConnection::IsClosed() const {
  std::lock_guard<std::mutex> lock(mu_);
  return closed_;
}

bool ClientConnection::PopNext(mdd::ServerMsg* msg) {
  std::unique_lock<std::mutex> lock(mu_);
  // Keep unsent data replaceable until the reader reports progress. A
  // control reply (including a pong) must not require data credit.
  auto full = [&] { return window_ != 0 && sent_ - consumed_ >= window_; };
  auto next = [&] {
    return full() ? std::find(ready_.begin(), ready_.end(), kControlChannel) : ready_.begin();
  };
  cv_.wait(lock, [&] { return closed_ || next() != ready_.end(); });
  const auto it = next();
  if (it == ready_.end()) return false;
  std::string id = std::move(*it);
  ready_.erase(it);
  auto& pending = queues_.at(id);
  auto& queue = pending.messages;
  *msg = std::move(queue.front());
  msg->set_generation(pending.generation);
  if (window_ && id != kControlChannel) msg->set_delivery_id(++sent_);
  queue.pop_front();
  if (!queue.empty()) ready_.push_back(std::move(id));
  return true;
}

uint64_t ClientConnection::TotalPending() const {
  std::lock_guard<std::mutex> lock(mu_);
  return TotalPendingLocked();
}

void ClientConnection::WriteLoop(PayloadCounters* counters) {
  mdd::ServerMsg msg;
  while (PopNext(&msg)) {
    if (!stream_->Write(msg)) {
      Close();
      return;
    }
    if (counters) {
      auto& bytes = msg.has_snapshot() ? counters->snapshots : counters->other;
      bytes.fetch_add(msg.ByteSizeLong(), std::memory_order_relaxed);
    }
  }
}

uint64_t ClientConnection::TotalPendingLocked() const {
  uint64_t total = 0;
  for (const auto& [_, queue] : queues_) {
    total += static_cast<uint64_t>(queue.messages.size());
  }
  return total;
}

Publisher::Publisher(SubscriptionManager* subscriptions) : subscriptions_(subscriptions) {
  // Lag is sampled at metrics-scrape time instead of being pushed from the
  // publish hot path, which would serialize every client on one mutex.
  common::GlobalMetrics().SetClientLagProvider([this] {
    std::vector<std::pair<std::string, uint64_t>> lags;
    std::lock_guard<std::mutex> lock(mu_);
    lags.reserve(clients_.size());
    for (const auto& [client_id, connection] : clients_) {
      lags.emplace_back(client_id, connection->TotalPending());
    }
    return lags;
  });
}

Publisher::~Publisher() { common::GlobalMetrics().SetClientLagProvider(nullptr); }

std::shared_ptr<ClientConnection> Publisher::RegisterClient(
    const std::string& client_id, grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream,
    size_t per_instrument_queue_limit) {
  auto connection =
      std::make_shared<ClientConnection>(client_id, stream, per_instrument_queue_limit);
  std::lock_guard<std::mutex> lock(mu_);
  clients_[client_id] = connection;
  return connection;
}

void Publisher::UnregisterClient(const std::string& client_id) {
  std::lock_guard<std::mutex> lock(mu_);
  clients_.erase(client_id);
}

void Publisher::SetSnapshotProvider(SnapshotProvider provider) {
  std::lock_guard<std::mutex> lock(mu_);
  snapshot_provider_ = std::move(provider);
}

std::shared_ptr<ClientConnection> Publisher::GetClient(const std::string& client_id) const {
  std::lock_guard<std::mutex> lock(mu_);
  const auto it = clients_.find(client_id);
  if (it == clients_.end()) {
    return nullptr;
  }
  return it->second;
}

bool Publisher::SendControl(const std::string& client_id, const mdd::ServerMsg& msg) {
  const auto client = GetClient(client_id);
  if (client == nullptr) {
    return false;
  }
  return client->Enqueue(kControlChannel, msg);
}

bool Publisher::SendSnapshotToClient(const std::string& client_id, const mdd::Snapshot& snapshot,
                                     uint64_t generation) {
  const auto client = GetClient(client_id);
  if (client == nullptr) {
    return false;
  }

  mdd::ServerMsg msg;
  msg.set_generation(generation);
  *msg.mutable_snapshot() = snapshot;
  const bool enqueued = client->EnqueueReset(snapshot.instrument_id(), msg);
  if (enqueued) {
    common::GlobalMetrics().IncrementSnapshots();
  }
  return enqueued;
}

bool Publisher::SendErrorToClient(const std::string& client_id, const std::string& instrument_id,
                                  const std::string& code, const std::string& message) {
  mdd::ServerMsg msg;
  auto* error = msg.mutable_error();
  error->set_instrument_id(instrument_id);
  error->set_code(code);
  error->set_message(message);
  return SendControl(client_id, msg);
}

void Publisher::PublishWatermark(const std::string& instrument_id, uint64_t seq) {
  mdd::ServerMsg msg;
  msg.mutable_watermark()->set_instrument_id(instrument_id);
  msg.mutable_watermark()->set_seq(seq);
  for (const auto& id : subscriptions_->SubscribersFor(instrument_id)) {
    if (auto client = GetClient(id)) client->Enqueue(instrument_id, msg);
  }
}

void Publisher::PublishIncremental(const mdd::Incremental& incremental) {
  const auto subscribers = subscriptions_->SubscribersFor(incremental.instrument_id());
  if (subscribers.empty()) {
    return;
  }

  std::vector<std::pair<std::string, std::shared_ptr<ClientConnection>>> targets;
  SnapshotProvider provider;
  {
    std::lock_guard<std::mutex> lock(mu_);
    provider = snapshot_provider_;
    targets.reserve(subscribers.size());
    for (const auto& client_id : subscribers) {
      const auto it = clients_.find(client_id);
      if (it != clients_.end()) {
        targets.emplace_back(client_id, it->second);
      }
    }
  }

  std::optional<mdd::ServerMsg> reset;
  mdd::ServerMsg msg;
  *msg.mutable_incremental() = incremental;
  const auto& id = incremental.instrument_id();
  for (const auto& [client_id, client] : targets) {
    if (client->Enqueue(id, msg)) {
      common::GlobalMetrics().IncrementIncrementals();
      continue;
    }
    if (client->IsClosed()) continue;

    // The caller holds the instrument publish lock. Recover at this sequence,
    // even if trading stops immediately after the overflow.
    common::GlobalMetrics().IncrementBackpressureDrops();
    if (!reset) {
      if (!provider) throw std::logic_error("missing snapshot provider");
      reset.emplace();
      *reset->mutable_snapshot() = provider(id, true, "BACKPRESSURE_RECOVERY");
    }
    if (client->EnqueueReset(id, *reset)) common::GlobalMetrics().IncrementSnapshots();
    if (common::Logger::Instance().DebugEnabled()) {
      common::Logger::Instance().LogDebug("backpressure_drop",
                                          {{"client_id", client_id}, {"instrument_id", id}});
    }
  }
}

void Publisher::PublishSnapshotToSubscribers(const std::string& instrument_id,
                                             const mdd::Snapshot& snapshot) {
  const auto subscribers = subscriptions_->SubscribersFor(instrument_id);
  for (const auto& client_id : subscribers) {
    SendSnapshotToClient(client_id, snapshot);
  }
}

}  // namespace mdd::server
