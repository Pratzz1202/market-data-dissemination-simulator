#include "client/client_session.h"

#include <chrono>
#include <optional>
#include <utility>

#include "common/logging.h"
#include "common/metrics.h"

namespace mdd::client {

namespace {
uint64_t SteadyNowNs() {
  const auto now =
      std::chrono::time_point_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now());
  return static_cast<uint64_t>(now.time_since_epoch().count());
}

// Separate from the gRPC writer so a blocked Write cannot prevent cancellation.
// The monitor borrows the RPC context only until its thread has joined.
class StreamWatch {
 public:
  StreamWatch(grpc::ClientContext& context, ClientSession& session, uint32_t timeout_ms)
      : timeout_(std::chrono::milliseconds(timeout_ms)) {
    if (timeout_ms == 0) return;
    thread_ = std::thread([this, &context, &session] {
      std::unique_lock<std::mutex> lock(mu_);
      while (!done_) {
        const auto last = last_read_;
        if (cv_.wait_until(lock, last + timeout_ / 2, [&] { return done_; })) break;
        if (last_read_ != last) continue;
        session.Ping();
        if (cv_.wait_until(lock, last + timeout_, [&] { return done_; })) break;
        if (last_read_ != last) continue;
        expired_ = true;
        context.TryCancel();
        break;
      }
    });
  }

  void Received() {
    if (timeout_.count() == 0) return;
    std::lock_guard<std::mutex> lock(mu_);
    last_read_ = Clock::now();
  }

  bool Finish() {
    if (thread_.joinable()) {
      {
        std::lock_guard<std::mutex> lock(mu_);
        done_ = true;
      }
      cv_.notify_one();
      thread_.join();
    }
    return expired_;
  }
  ~StreamWatch() { Finish(); }

 private:
  using Clock = std::chrono::steady_clock;
  Clock::duration timeout_;
  Clock::time_point last_read_ = Clock::now();
  std::mutex mu_;
  std::condition_variable cv_;
  std::thread thread_;
  bool done_ = false;
  bool expired_ = false;
};
}  // namespace

ClientSession::ClientSession(ClientSessionOptions options) : options_(std::move(options)) {
  if (options_.channel_override != nullptr) {
    channel_ = options_.channel_override;
  } else {
    channel_ = grpc::CreateChannel(options_.target, grpc::InsecureChannelCredentials());
  }
  stub_ = mdd::MarketDataService::NewStub(channel_);
}

ClientSession::~ClientSession() { Stop(); }

void ClientSession::Start() {
  std::lock_guard<std::mutex> lock(join_mu_);
  if (started_.exchange(true)) {
    return;
  }
  stop_.store(false);
  run_thread_ = std::thread([this] { Run(); });
}

void ClientSession::Stop() {
  if (!started_.load()) {
    return;
  }
  {
    std::lock_guard<std::mutex> lock(stop_mu_);
    stop_.store(true);
  }
  stop_cv_.notify_all();
  stream_connected_.store(false);
  {
    std::lock_guard<std::mutex> lock(stream_ctx_mu_);
    if (active_context_ != nullptr) {
      active_context_->TryCancel();
    }
  }
  {
    std::lock_guard<std::mutex> lock(queue_mu_);
    queue_cv_.notify_all();
  }
  if (std::this_thread::get_id() == run_thread_id_.load(std::memory_order_acquire)) {
    return;
  }
  std::lock_guard<std::mutex> lock(join_mu_);
  if (run_thread_.joinable()) {
    run_thread_.join();
  }
  started_.store(false);
}

void ClientSession::SetCallbacks(ClientSessionCallbacks callbacks) {
  callbacks_ = std::move(callbacks);
}

void ClientSession::Subscribe(const std::string& instrument_id, uint32_t depth,
                              uint64_t subscription_id) {
  {
    std::lock_guard<std::mutex> lock(desired_mu_);
    if (desired_subscriptions_.contains(instrument_id)) return;
    const uint64_t generation = subscription_counter_++;
    if (subscription_id == 0) subscription_id = generation;
    apply_engine_.SetSubscribed(instrument_id, depth);
    desired_subscriptions_[instrument_id] = DesiredSubscription{depth, subscription_id, generation};

    mdd::ClientMsg msg;
    auto* subscribe = msg.mutable_subscribe();
    subscribe->set_instrument_id(instrument_id);
    subscribe->set_requested_depth(depth);
    subscribe->set_subscription_id(subscription_id);
    subscribe->set_generation(generation);
    // Checked under desired_mu_: Run() flips stream_connected_ under the same
    // lock after snapshotting the desired set, so a concurrent Subscribe
    // either lands in that snapshot or observes connected and enqueues here —
    // never neither (which silently lost the subscription until reconnect).
    if (stream_connected_.load()) {
      Enqueue(msg);
    }
  }

  if (options_.verbose) {
    common::Logger::Instance().Log("subscribe_queued",
                                   {{"instrument_id", instrument_id},
                                    {"requested_depth", common::ToString(depth)},
                                    {"subscription_id", common::ToString(subscription_id)}});
  }
}

void ClientSession::Unsubscribe(const std::string& instrument_id) {
  std::lock_guard<std::mutex> lock(desired_mu_);
  desired_subscriptions_.erase(instrument_id);
  apply_engine_.OnUnsubscribed(instrument_id);

  mdd::ClientMsg msg;
  msg.mutable_unsubscribe()->set_instrument_id(instrument_id);
  if (stream_connected_.load()) {
    Enqueue(msg);
  }
}

void ClientSession::Ping() {
  if (!stream_connected_.load()) {
    return;
  }
  mdd::ClientMsg msg;
  msg.mutable_ping()->set_client_timestamp_ns(SteadyNowNs());
  Enqueue(msg);
}

std::optional<InstrumentState> ClientSession::GetInstrumentState(
    const std::string& instrument_id) const {
  return apply_engine_.GetState(instrument_id);
}

bool ClientSession::WaitInterruptible(uint32_t delay_ms) {
  if (delay_ms == 0) {
    return !stop_.load();
  }
  std::unique_lock<std::mutex> lock(stop_mu_);
  return !stop_cv_.wait_for(lock, std::chrono::milliseconds(delay_ms),
                            [&] { return stop_.load(); });
}

void ClientSession::Enqueue(const mdd::ClientMsg& msg) {
  std::lock_guard<std::mutex> lock(queue_mu_);
  outbound_queue_.push_back(msg);
  queue_cv_.notify_one();
}

bool ClientSession::WriteInitialHandshake(
    grpc::ClientReaderWriter<mdd::ClientMsg, mdd::ServerMsg>* stream) {
  mdd::ClientMsg hello;
  auto* payload = hello.mutable_hello();
  payload->set_schema_version(options_.schema_version);
  payload->set_max_inflight(options_.max_inflight);
  payload->set_client_build_id(options_.client_build_id);
  payload->add_capabilities("snapshot_incremental_v1");
  payload->add_capabilities("resync");
  payload->add_capabilities("reset");
  payload->add_capabilities("auto_reconnect");
  payload->add_capabilities("watermark");
  payload->add_capabilities("generation");
  return stream->Write(hello);
}

bool ClientSession::WriteCurrentSubscriptions(
    grpc::ClientReaderWriter<mdd::ClientMsg, mdd::ServerMsg>* stream) {
  // Leftovers from a previous connection attempt must not replay onto this
  // stream (the desired-set snapshot below already covers them).
  {
    std::lock_guard<std::mutex> lock(queue_mu_);
    outbound_queue_.clear();
  }

  std::unordered_map<std::string, DesiredSubscription> copy;
  {
    std::lock_guard<std::mutex> lock(desired_mu_);
    for (auto& [_, sub] : desired_subscriptions_) {
      sub.invalid_snapshot_retries = 0;
      sub.unresolved_invalid_snapshot = false;
      sub.invalid_snapshot_failure_counted = false;
    }
    copy = desired_subscriptions_;
    stream_connected_.store(true);
  }

  for (const auto& [instrument_id, sub] : copy) {
    mdd::ClientMsg msg;
    auto* subscribe = msg.mutable_subscribe();
    subscribe->set_instrument_id(instrument_id);
    subscribe->set_requested_depth(sub.depth);
    subscribe->set_subscription_id(sub.subscription_id);
    subscribe->set_generation(sub.generation);
    if (!stream->Write(msg)) {
      stream_connected_.store(false);
      return false;
    }
  }
  return true;
}

void ClientSession::Run() {
  run_thread_id_.store(std::this_thread::get_id(), std::memory_order_release);
  while (!stop_.load()) {
    grpc::ClientContext context;
    {
      std::lock_guard<std::mutex> lock(stream_ctx_mu_);
      if (stop_.load()) break;
      active_context_ = &context;
    }
    StreamWatch watch(context, *this, options_.read_timeout_ms);
    auto stream = stub_->Stream(&context);
    if (!stream) {
      watch.Finish();
      {
        std::lock_guard<std::mutex> lock(stream_ctx_mu_);
        active_context_ = nullptr;
      }
      if (!options_.auto_reconnect || !WaitInterruptible(options_.reconnect_delay_ms)) {
        break;
      }
      continue;
    }

    if (!WriteInitialHandshake(stream.get()) || !WriteCurrentSubscriptions(stream.get())) {
      stream->WritesDone();
      auto status = stream->Finish();
      if (watch.Finish() && callbacks_.on_error) callbacks_.on_error("STREAM_TIMEOUT");
      {
        std::lock_guard<std::mutex> lock(stream_ctx_mu_);
        active_context_ = nullptr;
      }
      stream_connected_.store(false);
      if (options_.verbose) {
        common::Logger::Instance().Log(
            "connect_failed",
            {{"target", options_.target},
             {"grpc_code", common::ToString(static_cast<int64_t>(status.error_code()))}});
      }
      if (stop_.load() || !options_.auto_reconnect) {
        break;
      }
      WaitInterruptible(options_.reconnect_delay_ms);
      continue;
    }

    if (options_.verbose) {
      common::Logger::Instance().Log("connected", {{"target", options_.target}});
    }
    if (callbacks_.on_connected) {
      callbacks_.on_connected();
    }

    std::atomic<bool> stream_active{true};
    std::thread writer_thread(
        [this, &stream, &stream_active] { WriterLoop(stream.get(), &stream_active); });

    mdd::ServerMsg incoming;
    while (!stop_.load() && stream_active.load() && stream->Read(&incoming)) {
      watch.Received();
      const bool data =
          incoming.has_snapshot() || incoming.has_incremental() || incoming.has_watermark();
      if (data && (!incoming.generation() || (options_.max_inflight && !incoming.delivery_id()))) {
        if (callbacks_.on_error)
          callbacks_.on_error(!incoming.generation() ? "MISSING_GENERATION"
                                                     : "MISSING_DELIVERY_ID");
        context.TryCancel();
        break;
      }
      HandleServerMessage(incoming);
      // Acknowledge consumption even when the generation is stale or the
      // message caused a resync. Only the apply engine advances book state.
      if (data && options_.max_inflight) {
        mdd::ClientMsg receipt;
        receipt.set_consumed_through(incoming.delivery_id());
        Enqueue(receipt);
      }
    }

    {
      std::lock_guard<std::mutex> lock(queue_mu_);
      stream_active.store(false);
    }
    stream_connected_.store(false);
    apply_engine_.OnDisconnect();
    queue_cv_.notify_all();
    if (writer_thread.joinable()) {
      writer_thread.join();
    }

    {
      std::lock_guard<std::mutex> lock(queue_mu_);
      outbound_queue_.clear();
    }

    stream->WritesDone();
    auto status = stream->Finish();
    if (watch.Finish() && !stop_.load()) {
      if (options_.verbose) common::Logger::Instance().Log("stream_timeout", {});
      if (callbacks_.on_error) callbacks_.on_error("STREAM_TIMEOUT");
    }
    {
      std::lock_guard<std::mutex> lock(stream_ctx_mu_);
      active_context_ = nullptr;
    }

    if (options_.verbose) {
      common::Logger::Instance().Log(
          "disconnected",
          {{"target", options_.target},
           {"grpc_code", common::ToString(static_cast<int64_t>(status.error_code()))}});
    }
    if (callbacks_.on_disconnected) {
      callbacks_.on_disconnected();
    }

    if (!stop_.load()) {
      RecordDisconnectInvalidSnapshotFailures();
    }

    if (stop_.load() || !options_.auto_reconnect) {
      break;
    }

    WaitInterruptible(options_.reconnect_delay_ms);
  }
}

void ClientSession::WriterLoop(grpc::ClientReaderWriter<mdd::ClientMsg, mdd::ServerMsg>* stream,
                               std::atomic<bool>* stream_active) {
  while (!stop_.load() && stream_active->load()) {
    mdd::ClientMsg outgoing;
    {
      std::unique_lock<std::mutex> lock(queue_mu_);
      queue_cv_.wait(
          lock, [&] { return stop_.load() || !stream_active->load() || !outbound_queue_.empty(); });
      if (stop_.load() || !stream_active->load()) {
        break;
      }
      if (outbound_queue_.empty()) {
        continue;
      }
      outgoing = outbound_queue_.front();
      outbound_queue_.pop_front();
    }

    if (!stream->Write(outgoing)) {
      stream_active->store(false);
      break;
    }
  }
}

void ClientSession::RequestResync(const std::string& instrument_id, const std::string& reason,
                                  uint64_t last_seq_seen, uint64_t generation, bool retry) {
  {
    std::lock_guard<std::mutex> lock(desired_mu_);
    const auto sub = desired_subscriptions_.find(instrument_id);
    if (!stream_connected_.load() || sub == desired_subscriptions_.end() ||
        sub->second.generation != generation)
      return;
    if (retry) apply_engine_.EndResync(instrument_id);
    if (!apply_engine_.BeginResync(instrument_id)) return;
    mdd::ClientMsg msg;
    auto* resync = msg.mutable_resync_request();
    resync->set_instrument_id(instrument_id);
    resync->set_reason(reason);
    resync->set_last_seq_seen(last_seq_seen);
    Enqueue(msg);
  }

  if (options_.verbose) {
    common::Logger::Instance().Log("resync_requested",
                                   {{"instrument_id", instrument_id},
                                    {"reason", reason},
                                    {"last_seq_seen", common::ToString(last_seq_seen)}});
  }

  if (callbacks_.on_resync_requested) {
    callbacks_.on_resync_requested(instrument_id);
  }
}

void ClientSession::RecordDisconnectInvalidSnapshotFailures() {
  struct PersistentHit {
    std::string instrument_id;
    uint64_t retries = 0;
    uint64_t failures = 0;
  };
  std::optional<PersistentHit> hit;
  {
    std::lock_guard<std::mutex> lock(desired_mu_);
    for (auto& [instrument_id, sub] : desired_subscriptions_) {
      if (!sub.unresolved_invalid_snapshot) {
        continue;
      }
      sub.unresolved_invalid_snapshot = false;
      if (!sub.invalid_snapshot_failure_counted) {
        ++sub.invalid_snapshot_failures;
        sub.invalid_snapshot_failure_counted = true;
      }
      if (!hit && options_.max_invalid_snapshot_reconnects > 0 &&
          sub.invalid_snapshot_failures >=
              static_cast<uint64_t>(options_.max_invalid_snapshot_reconnects)) {
        hit = PersistentHit{instrument_id, sub.invalid_snapshot_retries,
                            sub.invalid_snapshot_failures};
      }
    }
  }
  if (!hit) {
    return;
  }
  if (options_.verbose) {
    common::Logger::Instance().Log("persistent_invalid_snapshot",
                                   {{"instrument_id", hit->instrument_id},
                                    {"retries", common::ToString(hit->retries)},
                                    {"reconnect_failures", common::ToString(hit->failures)}});
  }
  {
    std::lock_guard<std::mutex> stop_lock(stop_mu_);
    stop_.store(true);
  }
  stop_cv_.notify_all();
  if (callbacks_.on_error) {
    callbacks_.on_error("PERSISTENT_INVALID_SNAPSHOT");
  }
}

void ClientSession::HandleServerMessage(const mdd::ServerMsg& msg) {
  // Check after any artificial delay, under the same lock as subscribe and
  // unsubscribe. Never hold this lock while calling user code.
  std::unique_lock<std::mutex> lock(desired_mu_, std::defer_lock);
  auto current = [&](const std::string& id) {
    lock.lock();
    const auto it = desired_subscriptions_.find(id);
    return it != desired_subscriptions_.end() && it->second.generation == msg.generation();
  };
  switch (msg.payload_case()) {
    case mdd::ServerMsg::kServerHello: {
      if (options_.verbose) {
        common::Logger::Instance().Log(
            "server_hello_received",
            {{"schema_version", common::ToString(msg.server_hello().schema_version())},
             {"server_build_id", msg.server_hello().server_build_id()}});
      }
      break;
    }
    case mdd::ServerMsg::kWatermark: {
      if (!current(msg.watermark().instrument_id())) return;
      const auto result = apply_engine_.OnWatermark(msg.watermark());
      lock.unlock();
      if (result.decision == ApplyDecision::kNeedResync) {
        RequestResync(msg.watermark().instrument_id(), result.reason, result.expected_prev,
                      msg.generation());
      }
      break;
    }
    case mdd::ServerMsg::kSnapshot: {
      const auto& id = msg.snapshot().instrument_id();
      if (!current(id)) return;
      const bool applied = apply_engine_.OnSnapshot(msg.snapshot());
      auto sub_it = desired_subscriptions_.find(id);
      if (applied) {
        if (sub_it != desired_subscriptions_.end()) {
          if (sub_it->second.invalid_snapshot_retries > 0 ||
              sub_it->second.unresolved_invalid_snapshot) {
            sub_it->second.invalid_snapshot_failures = 0;
          }
          sub_it->second.invalid_snapshot_retries = 0;
          sub_it->second.unresolved_invalid_snapshot = false;
          sub_it->second.invalid_snapshot_failure_counted = false;
        }
        lock.unlock();
      } else {
        uint64_t retries = 1;
        uint64_t total_failures = 0;
        bool already_counted = false;
        if (sub_it != desired_subscriptions_.end()) {
          ++sub_it->second.invalid_snapshot_retries;
          sub_it->second.unresolved_invalid_snapshot = true;
          retries = sub_it->second.invalid_snapshot_retries;
          total_failures = sub_it->second.invalid_snapshot_failures;
          already_counted = sub_it->second.invalid_snapshot_failure_counted;
        }
        const uint64_t last_seq = apply_engine_.LastSeq(id).value_or(0);
        if (retries <= static_cast<uint64_t>(options_.max_invalid_snapshot_retries)) {
          lock.unlock();
          RequestResync(id, "INVALID_SNAPSHOT", last_seq, msg.generation(), true);
        } else {
          if (sub_it != desired_subscriptions_.end()) {
            sub_it->second.unresolved_invalid_snapshot = false;
            if (!already_counted) {
              total_failures = ++sub_it->second.invalid_snapshot_failures;
              sub_it->second.invalid_snapshot_failure_counted = true;
            }
          }
          const bool persistent =
              options_.max_invalid_snapshot_reconnects > 0 &&
              total_failures >= static_cast<uint64_t>(options_.max_invalid_snapshot_reconnects);
          lock.unlock();
          if (options_.verbose) {
            common::Logger::Instance().Log(
                persistent ? "persistent_invalid_snapshot" : "invalid_snapshot_limit",
                {{"instrument_id", id},
                 {"retries", common::ToString(retries)},
                 {"reconnect_failures", common::ToString(total_failures)}});
          }
          if (persistent) {
            {
              std::lock_guard<std::mutex> stop_lock(stop_mu_);
              stop_.store(true);
            }
            stop_cv_.notify_all();
          }
          if (callbacks_.on_error) {
            callbacks_.on_error(persistent ? "PERSISTENT_INVALID_SNAPSHOT"
                                           : "INVALID_SNAPSHOT_LIMIT");
          }
          std::lock_guard<std::mutex> ctx_lock(stream_ctx_mu_);
          if (active_context_ != nullptr) {
            active_context_->TryCancel();
          }
        }
        break;
      }
      if (msg.snapshot().server_timestamp_ns() > 0 && callbacks_.on_snapshot_latency_ns) {
        const auto now = common::NowNs();
        if (now >= msg.snapshot().server_timestamp_ns())
          callbacks_.on_snapshot_latency_ns(now - msg.snapshot().server_timestamp_ns());
      }
      if (options_.verbose) {
        common::Logger::Instance().Log(
            "snapshot_received", {{"instrument_id", msg.snapshot().instrument_id()},
                                  {"snapshot_seq", common::ToString(msg.snapshot().snapshot_seq())},
                                  {"is_reset", common::ToString(msg.snapshot().is_reset())}});
      }
      if (callbacks_.on_snapshot) {
        callbacks_.on_snapshot(msg.snapshot());
      }
      break;
    }
    case mdd::ServerMsg::kIncremental: {
      if (options_.incremental_processing_delay_ms > 0 &&
          !WaitInterruptible(options_.incremental_processing_delay_ms)) {
        return;
      }
      if (!current(msg.incremental().instrument_id())) return;
      const auto result = apply_engine_.OnIncremental(msg.incremental());
      if (result.decision == ApplyDecision::kApplied) {
        const auto sub_it = desired_subscriptions_.find(msg.incremental().instrument_id());
        if (sub_it != desired_subscriptions_.end()) {
          sub_it->second.invalid_snapshot_failures = 0;
          sub_it->second.unresolved_invalid_snapshot = false;
          sub_it->second.invalid_snapshot_failure_counted = false;
        }
      }
      lock.unlock();
      if (result.decision == ApplyDecision::kApplied) {
        if (msg.incremental().server_timestamp_ns() > 0 && callbacks_.on_incremental_latency_ns) {
          const auto now = common::NowNs();
          if (now >= msg.incremental().server_timestamp_ns())
            callbacks_.on_incremental_latency_ns(now - msg.incremental().server_timestamp_ns());
        }
        if (callbacks_.on_incremental_msg) {
          callbacks_.on_incremental_msg(msg.incremental());
        }
        if (callbacks_.on_incremental) {
          callbacks_.on_incremental();
        }

        if (options_.verbose) {
          common::Logger::Instance().LogDebug("incremental_applied",
                                              {{"instrument_id", msg.incremental().instrument_id()},
                                               {"seq", common::ToString(result.seq)}});
        }
      } else if (result.decision == ApplyDecision::kNeedResync) {
        if (options_.verbose) {
          common::Logger::Instance().Log("gap_detected",
                                         {{"instrument_id", msg.incremental().instrument_id()},
                                          {"expected_prev", common::ToString(result.expected_prev)},
                                          {"got_prev", common::ToString(result.got_prev)},
                                          {"reason", result.reason}});
        }
        RequestResync(msg.incremental().instrument_id(), result.reason, result.expected_prev,
                      msg.generation());
      }
      break;
    }
    case mdd::ServerMsg::kUnsubscribed: {
      // Unsubscribe clears local state immediately. A late acknowledgement
      // must not clear a newer subscription to the same instrument.
      if (options_.verbose) {
        common::Logger::Instance().Log("unsubscribed_received",
                                       {{"instrument_id", msg.unsubscribed().instrument_id()},
                                        {"reason", msg.unsubscribed().reason()}});
      }
      break;
    }
    case mdd::ServerMsg::kError: {
      if (options_.verbose) {
        common::Logger::Instance().Log("server_error",
                                       {{"instrument_id", msg.error().instrument_id()},
                                        {"code", msg.error().code()},
                                        {"message", msg.error().message()}});
      }
      if (callbacks_.on_error) {
        callbacks_.on_error(msg.error().code());
      }
      break;
    }
    case mdd::ServerMsg::kPong: {
      const uint64_t now = SteadyNowNs();
      const uint64_t sent = msg.pong().client_timestamp_ns();
      const uint64_t rtt = now >= sent ? now - sent : 0;
      if (options_.verbose) {
        common::Logger::Instance().Log(
            "pong_received",
            {{"rtt_ns", common::ToString(rtt)},
             {"server_timestamp_ns", common::ToString(msg.pong().server_timestamp_ns())}});
      }
      break;
    }
    case mdd::ServerMsg::PAYLOAD_NOT_SET:
      break;
  }
}

}  // namespace mdd::client
