#include "server/market_data_service.h"

#include <algorithm>
#include <chrono>
#include <sstream>
#include <stdexcept>

#include "common/logging.h"
#include "common/metrics.h"
#include "common/schedule.h"

namespace mdd::server {

MarketDataServiceImpl::MarketDataServiceImpl(RuntimeConfig runtime_config, uint64_t seed,
                                             ServiceOptions options)
    : runtime_config_(std::move(runtime_config)),
      options_(std::move(options)),
      simulator_(runtime_config_, seed),
      publisher_(&subscriptions_) {
  publisher_.SetCheckpointProvider(
      [this](const std::string& id) { return simulator_.BuildWatermark(id); });
  publisher_.SetSnapshotProvider(
      [this](const std::string& instrument_id, bool is_reset, const std::string& reason) {
        return simulator_.BuildSnapshot(instrument_id, 0, is_reset, reason);
      });

  for (const auto& instrument_id : simulator_.InstrumentIds()) {
    publish_mu_[instrument_id];
    last_tick_[instrument_id].store(0);
  }

  if (!options_.record_path.empty()) {
    std::string error;
    if (!recorder_.Open(options_.record_path, &error)) {
      throw std::runtime_error(error);
    }
  }
}

MarketDataServiceImpl::~MarketDataServiceImpl() { StopSimulation(); }

void MarketDataServiceImpl::StartSimulation() {
  const bool was_running = running_.exchange(true);
  if (was_running) {
    return;
  }

  // Baseline snapshots make fresh recordings replayable without gaps; the
  // first recorded incremental would otherwise have no predecessor state and
  // strict replay would flag it.
  if (recorder_.Enabled()) {
    for (const auto& instrument_id : simulator_.InstrumentIds()) {
      recorder_.RecordSnapshot(
          simulator_.BuildSnapshot(instrument_id, 0, false, "RECORD_BASELINE"));
    }
  }

  for (const auto& cfg : runtime_config_.instruments) {
    simulator_threads_.emplace_back([this, &cfg] { RunInstrumentLoop(cfg); });
  }
}

bool MarketDataServiceImpl::StopSimulation() {
  if (!running_.exchange(false)) return true;

  for (auto& thread : simulator_threads_) {
    if (thread.joinable()) {
      thread.join();
    }
  }
  simulator_threads_.clear();
  return recorder_.Close();
}

grpc::Status MarketDataServiceImpl::Stream(
    grpc::ServerContext* context,
    grpc::ServerReaderWriter<mdd::ServerMsg, mdd::ClientMsg>* stream) {
  const std::string client_id = "client-" + common::ToString(client_counter_.fetch_add(1) + 1);

  subscriptions_.AddClient(client_id);
  common::GlobalMetrics().SetConnectedClients(subscriptions_.ConnectedClients());
  auto connection =
      publisher_.RegisterClient(client_id, stream, options_.queue_limit_per_instrument);

  common::Logger::Instance().Log("client_connected", {{"client_id", client_id}});

  std::thread writer_thread([this, connection] {
    connection->WriteLoop(options_.measure_payload ? &payload_ : nullptr);
  });

  mdd::ServerMsg hello;
  auto* server_hello = hello.mutable_server_hello();
  server_hello->set_schema_version(1);
  server_hello->set_client_id(client_id);
  server_hello->add_capabilities("delta_conflation");
  server_hello->set_server_build_id(options_.server_build_id);
  server_hello->add_capabilities("snapshot_incremental_v1");
  server_hello->add_capabilities("resync");
  server_hello->add_capabilities("reset");
  server_hello->add_capabilities("watermark");
  server_hello->add_capabilities("generation");
  server_hello->add_capabilities("delivery_window");
  publisher_.SendControl(client_id, hello);

  mdd::ClientMsg incoming;
  bool first = true;
  while (stream->Read(&incoming)) {
    if (first && incoming.has_hello()) {
      connection->SetWindow(incoming.hello().max_inflight());
      for (const auto& cap : incoming.hello().capabilities())
        if (cap == "delta_conflation") connection->EnableConflation();
    }
    first = false;
    switch (incoming.payload_case()) {
      case mdd::ClientMsg::kHello: {
        if (incoming.hello().schema_version() > 1) {
          publisher_.SendErrorToClient(client_id, "", "UNSUPPORTED_SCHEMA",
                                       "client schema_version unsupported");
        }
        break;
      }
      case mdd::ClientMsg::kConsumedThrough:
        if (!connection->Acknowledge(incoming.consumed_through()))
          publisher_.SendErrorToClient(client_id, "", "INVALID_RECEIPT", "invalid delivery id");
        break;
      case mdd::ClientMsg::kSubscribe:
        HandleSubscribe(client_id, incoming.subscribe());
        break;
      case mdd::ClientMsg::kUnsubscribe:
        HandleUnsubscribe(client_id, incoming.unsubscribe());
        break;
      case mdd::ClientMsg::kResyncRequest:
        HandleResync(client_id, incoming.resync_request());
        break;
      case mdd::ClientMsg::kPing:
        HandlePing(client_id, incoming.ping());
        break;
      case mdd::ClientMsg::PAYLOAD_NOT_SET:
        publisher_.SendErrorToClient(client_id, "", "EMPTY_MESSAGE", "empty client message");
        break;
    }
    if (connection->IsClosed()) {
      context->TryCancel();
      break;
    }
  }

  connection->Close();
  if (writer_thread.joinable()) {
    writer_thread.join();
  }

  subscriptions_.RemoveClient(client_id);
  common::GlobalMetrics().SetConnectedClients(subscriptions_.ConnectedClients());
  publisher_.UnregisterClient(client_id);
  common::Logger::Instance().Log("client_disconnected",
                                 {{"client_id", client_id}, {"reason", "stream_closed"}});

  return grpc::Status::OK;
}

void MarketDataServiceImpl::HandleSubscribe(const std::string& client_id,
                                            const mdd::Subscribe& subscribe) {
  const std::string& instrument_id = subscribe.instrument_id();
  if (!simulator_.HasInstrument(instrument_id)) {
    publisher_.SendErrorToClient(client_id, instrument_id, "UNKNOWN_INSTRUMENT",
                                 "instrument does not exist");
    return;
  }

  std::lock_guard<std::mutex> publish_lock(publish_mu_.at(instrument_id));

  if (!subscriptions_.Subscribe(client_id, instrument_id, subscribe.requested_depth(),
                                subscribe.subscription_id())) {
    publisher_.SendErrorToClient(client_id, instrument_id, "ALREADY_SUBSCRIBED",
                                 "duplicate subscribe rejected");
    return;
  }

  common::Logger::Instance().Log(
      "subscribe", {{"client_id", client_id},
                    {"instrument_id", instrument_id},
                    {"subscription_id", common::ToString(subscribe.subscription_id())}});

  // Full-depth snapshot; requested_depth is a client display preference and
  // must not truncate protocol state (see Simulator::BuildSnapshot).
  const auto snapshot = simulator_.BuildSnapshot(instrument_id, 0, false, "SUBSCRIBE");
  publisher_.SendSnapshotToClient(client_id, snapshot, subscribe.generation());
  common::Logger::Instance().Log("snapshot_sent",
                                 {{"client_id", client_id},
                                  {"instrument_id", instrument_id},
                                  {"snapshot_seq", common::ToString(snapshot.snapshot_seq())}});
}

void MarketDataServiceImpl::HandleUnsubscribe(const std::string& client_id,
                                              const mdd::Unsubscribe& unsubscribe) {
  const std::string& instrument_id = unsubscribe.instrument_id();
  if (!simulator_.HasInstrument(instrument_id)) {
    publisher_.SendErrorToClient(client_id, instrument_id, "UNKNOWN_INSTRUMENT",
                                 "instrument does not exist");
    return;
  }
  std::lock_guard<std::mutex> publish_lock(publish_mu_.at(instrument_id));
  if (!subscriptions_.Unsubscribe(client_id, instrument_id)) {
    publisher_.SendErrorToClient(client_id, instrument_id, "NOT_SUBSCRIBED",
                                 "cannot unsubscribe a non-subscribed instrument");
    return;
  }

  mdd::ServerMsg msg;
  auto* unsub = msg.mutable_unsubscribed();
  unsub->set_instrument_id(instrument_id);
  unsub->set_reason("CLIENT_REQUEST");
  publisher_.SendControl(client_id, msg);
}

void MarketDataServiceImpl::HandleResync(const std::string& client_id,
                                         const mdd::ResyncRequest& resync_request) {
  const std::string& instrument_id = resync_request.instrument_id();
  if (!simulator_.HasInstrument(instrument_id)) {
    publisher_.SendErrorToClient(client_id, instrument_id, "UNKNOWN_INSTRUMENT",
                                 "resync requested for unknown instrument");
    return;
  }

  std::lock_guard<std::mutex> publish_lock(publish_mu_.at(instrument_id));

  if (!subscriptions_.IsSubscribed(client_id, instrument_id)) {
    publisher_.SendErrorToClient(client_id, instrument_id, "NOT_SUBSCRIBED",
                                 "resync requires an active subscription");
    return;
  }
  const auto snapshot =
      simulator_.BuildSnapshot(instrument_id, 0, true, "CLIENT_RESYNC:" + resync_request.reason());

  if (!publisher_.SendSnapshotToClient(client_id, snapshot)) return;
  common::GlobalMetrics().IncrementResyncs();
  common::Logger::Instance().Log(
      "resync_served", {{"client_id", client_id},
                        {"instrument_id", instrument_id},
                        {"last_seq_seen", common::ToString(resync_request.last_seq_seen())}});
}

void MarketDataServiceImpl::HandlePing(const std::string& client_id, const mdd::Ping& ping) {
  mdd::ServerMsg msg;
  auto* pong = msg.mutable_pong();
  pong->set_client_timestamp_ns(ping.client_timestamp_ns());
  pong->set_server_timestamp_ns(common::NowNs());
  publisher_.SendControl(client_id, msg);
}

common::Progress MarketDataServiceImpl::Inspect(const std::string& client, const std::string& id,
                                                uint64_t last_rx, uint64_t callback_since) const {
  const auto tick = last_tick_.at(id).load();
  const auto p = publisher_.Inspect(client, id);
  return {common::ElapsedNs(tick),           common::ElapsedNs(last_rx),
          common::ElapsedNs(callback_since), common::ElapsedNs(p.writing_since_ns),
          p.full || p.pending > 0,           simulator_.UpdatesPerSec(id) == 0,
          tick && last_rx && !client.empty()};
}

std::string MarketDataServiceImpl::ProgressMetrics() const {
  std::ostringstream out;
  for (const auto& [id, tick] : last_tick_) {
    std::string label;
    for (char c : id) {
      if (c == '\\' || c == '"') label += '\\';
      if (c == '\n')
        label += "\\n";
      else
        label += c;
    }
    out << "mdd_instrument_loop_stall_seconds{instrument=\"" << label << "\"} "
        << static_cast<double>(common::ElapsedNs(tick.load())) / 1e9 << "\n";
  }
  return out.str() + publisher_.FlowMetrics();
}

void MarketDataServiceImpl::RunInstrumentLoop(const InstrumentRuntimeConfig& cfg) {
  const auto& instrument_id = cfg.instrument_id;
  auto& tick = last_tick_.at(instrument_id);
  using Clock = std::chrono::steady_clock;
  constexpr auto heartbeat = std::chrono::milliseconds(250);
  const common::Schedule schedule(cfg.updates_per_sec, cfg.burst_multiplier, cfg.burst_period_ms,
                                  cfg.burst_duty_ppm);
  const auto start = Clock::now();
  tick.store(common::MonotonicNs());
  auto next = cfg.updates_per_sec ? start : Clock::time_point::max();
  uint64_t index = 0;
  auto check_at = start + heartbeat;
  std::mutex& publish_mu = publish_mu_.at(instrument_id);
  auto& logger = common::Logger::Instance();

  while (running_.load()) {
    std::this_thread::sleep_until(std::min(next, check_at));
    if (!running_.load()) break;
    const auto now = Clock::now();
    try {
      std::lock_guard<std::mutex> publish_lock(publish_mu);
      tick.store(common::MonotonicNs());
      if (now >= check_at) {
        check_at = now + heartbeat;
        publisher_.PublishWatermark(simulator_.BuildWatermark(instrument_id));
      }
      if (now < next) continue;
      const auto due =
          std::chrono::duration_cast<std::chrono::nanoseconds>(next.time_since_epoch()).count();
      next = start + schedule.Offset(++index);
      const auto incremental = simulator_.GenerateIncremental(instrument_id, due);
      if (options_.on_generated) options_.on_generated(incremental);

      // The record stream captures generated truth. --drop_every_n simulates
      // publish loss only, so dropped seqs are still recorded and replays
      // stay gap-free.
      if (recorder_.Enabled()) {
        recorder_.RecordIncremental(incremental);
      }

      if (options_.drop_every_n > 0 && incremental.seq() % options_.drop_every_n == 0) {
        const auto subscribers = subscriptions_.SubscribersFor(instrument_id);
        const uint64_t dropped_subscribers = static_cast<uint64_t>(subscribers.size());
        if (dropped_subscribers > 0) {
          common::GlobalMetrics().IncrementLossSimulatedDrops(dropped_subscribers);
        }
        logger.Log("loss_simulation_drop",
                   {{"instrument_id", instrument_id},
                    {"seq", common::ToString(incremental.seq())},
                    {"dropped_subscribers", common::ToString(dropped_subscribers)}});
      } else {
        publisher_.PublishIncremental(incremental);
        if (logger.DebugEnabled()) {
          logger.LogDebug(
              "incremental_sent",
              {{"instrument_id", instrument_id},
               {"seq", common::ToString(incremental.seq())},
               {"client_count",
                common::ToString(subscriptions_.SubscribersFor(instrument_id).size())}});
        }
      }

      if (simulator_.ShouldEmitReset(instrument_id)) {
        const auto reset_snapshot =
            simulator_.BuildSnapshot(instrument_id, 0, true, "SIMULATED_RESET");
        publisher_.PublishSnapshotToSubscribers(instrument_id, reset_snapshot);
        if (recorder_.Enabled()) {
          recorder_.RecordSnapshot(reset_snapshot);
        }
      }
    } catch (const std::exception& ex) {
      common::Logger::Instance().Log("simulation_error",
                                     {{"instrument_id", instrument_id}, {"message", ex.what()}});
    }
  }
}

}  // namespace mdd::server
