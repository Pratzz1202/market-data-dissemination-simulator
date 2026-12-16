#include "server/publisher.h"

#include <algorithm>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <utility>

#include "common/logging.h"
#include "common/metrics.h"
#include "common/progress.h"
#include "server/conflation.h"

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

void ClientConnection::EnableConflation() {
  std::lock_guard lock(mu_);
  conflate_ = true;
}
ClientConnection::Progress ClientConnection::Inspect(const std::string& id) const {
  std::lock_guard lock(mu_);
  auto it = queues_.find(id);
  return {it == queues_.end() ? 0 : it->second.messages.size(),
          window_ && sent_ - consumed_ >= window_, writing_since_.load()};
}

ClientConnection::Progress Publisher::Inspect(const std::string& client,
                                              const std::string& id) const {
  const auto connection = GetClient(client);
  return connection ? connection->Inspect(id) : ClientConnection::Progress{};
}

std::string ClientConnection::QueueMetrics() const {
  std::ostringstream out;
  std::lock_guard lock(mu_);
  for (const auto& [id, pending] : queues_) {
    if (id == kControlChannel || !pending.generation) continue;
    out << "mdd_pending{client_id=\"" << common::MetricLabel(client_id_) << "\",instrument=\""
        << common::MetricLabel(id) << "\"} " << pending.messages.size() << "\n";
  }
  return out.str();
}

std::string Publisher::FlowMetrics() const {
  std::lock_guard lock(mu_);
  std::ostringstream out;
  for (const auto& [id, client] : clients_) {
    out << client->QueueMetrics();
    const auto progress = client->Inspect("");
    out << "mdd_delivery_window_full{client_id=\"" << id << "\"} " << progress.full << "\n"
        << "mdd_write_seconds{client_id=\"" << id << "\"} "
        << static_cast<double>(common::ElapsedNs(progress.writing_since_ns)) / 1e9 << "\n";
  }
  return out.str();
}

bool ClientConnection::Enqueue(const std::string& instrument_id, const mdd::ServerMsg& msg,
                               const Checkpoint& checkpoint) {
  std::lock_guard<std::mutex> lock(mu_);
  if (closed_) return false;

  auto& pending = queues_[instrument_id];
  auto& queue = pending.messages;
  if (msg.has_watermark() && !queue.empty()) return true;
  if (msg.has_incremental()) {
    const auto& inc = msg.incremental();
    if (msg.generation() && msg.generation() != pending.generation) return false;
    if (conflate_ && pending.generation) {
      if (inc.instrument_id() != instrument_id || !common::Follows(inc, pending.tail_seq))
        return false;
      if (queue.size() >= per_instrument_queue_limit_ && !queue.empty() &&
          queue.back().has_incremental()) {
        auto& tail = *queue.back().mutable_incremental();
        const auto* end =
            tail.has_book_crc32c() && !inc.has_book_crc32c() && checkpoint ? checkpoint() : nullptr;
        if (!MergeTail(tail, inc, pending.budget, end)) return false;
        pending.tail_seq = inc.seq();
        return true;
      }
    }
    if (!queue.empty() && queue.back().has_watermark()) {
      queue.back() = msg;
      pending.tail_seq = inc.seq();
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
  if (msg.has_incremental()) pending.tail_seq = msg.incremental().seq();
  cv_.notify_one();
  return true;
}

bool ClientConnection::EnqueueReset(const std::string& instrument_id, const mdd::ServerMsg& msg) {
  std::lock_guard<std::mutex> lock(mu_);
  if (closed_) return false;
  auto& pending = queues_[instrument_id];
  if (msg.generation() != 0) pending.generation = msg.generation();
  if (msg.has_snapshot()) {
    pending.tail_seq = msg.snapshot().snapshot_seq();
    pending.budget =
        (static_cast<size_t>(msg.snapshot().bids_size()) + msg.snapshot().asks_size()) / 2;
  }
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
    writing_since_.store(common::MonotonicNs());
    const bool ok = stream_->Write(msg);
    writing_since_.store(0);
    if (!ok) {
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

void Publisher::PublishWatermark(const mdd::Watermark& watermark) {
  mdd::ServerMsg msg;
  *msg.mutable_watermark() = watermark;
  const auto& instrument_id = watermark.instrument_id();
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
  // The instrument publish lock holds the source at this sequence.
  // Compute at most one extra end-of-batch CRC across all subscribers.
  std::optional<mdd::Watermark> end_state;
  const ClientConnection::Checkpoint checkpoint = [&]() -> const mdd::Watermark* {
    if (!checkpoint_) return nullptr;
    if (!end_state) end_state = checkpoint_(id);
    return &*end_state;
  };
  for (const auto& [client_id, client] : targets) {
    if (client->Enqueue(id, msg, checkpoint)) {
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
