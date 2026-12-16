#include <fcntl.h>
#include <grpcpp/grpcpp.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "client/client_session.h"
#include "common/config_loader.h"
#include "common/hdr_histogram.h"
#include "common/logging.h"
#include "common/metrics.h"
#include "common/parse.h"
#include "server/instrument_config.h"
#include "server/market_data_service.h"
#include "tools/fanout.h"
#include "tools/remote_progress.h"

namespace {

struct CliOptions {
  std::string host = "localhost:50051";
  std::string server_metrics_endpoint;
  uint32_t clients = 10;
  uint32_t duration_sec = 30;
  uint32_t warmup_sec = 1;
  std::optional<uint32_t> slow_clients;
  bool measure_fanout = false;
  bool loopback = false;
  uint32_t max_inflight = 0;
  uint32_t max_ack_delay_ms = 0;
  bool conflate = false;
  uint32_t depth = 10;
  uint32_t incremental_processing_delay_ms = 0;
  uint32_t snapshot_processing_delay_ms = 0;
  uint32_t snapshot_ns_per_level = 0;
  uint32_t stall_timeout_ms = 0;
  std::vector<std::string> instruments;

  std::string inprocess_config;
  uint32_t synthetic_instruments = 0;
  uint64_t seed = 123;
  uint32_t drop_every_n = 0;
  size_t queue_limit_per_instrument = 256;

  bool verbose_logs = false;
  bool help = false;
};

// Use the same half-open interval for source and application timestamps.
// A late wakeup of the measuring thread must not include part of the next
// burst. Arm once, before the first measured callback.
class ObservationWindow {
 public:
  void Start(uint64_t begin, uint64_t duration) {
    duration_ = duration;
    begin_.store(begin, std::memory_order_release);
  }
  bool Contains(uint64_t stamp) const {
    const auto begin = begin_.load(std::memory_order_acquire);
    return begin && stamp >= begin && stamp - begin < duration_;
  }

 private:
  std::atomic<uint64_t> begin_{0};
  uint64_t duration_ = 0;
};

struct InProcessHarness {
  bool Start(const CliOptions& options, std::vector<std::string>* instruments, std::string* error) {
    mdd::InstrumentsConfig config_proto;
    std::string config_error;
    if (!mdd::common::LoadConfigFromJson(options.inprocess_config, &config_proto, &config_error)) {
      if (error != nullptr) {
        *error = "inprocess config error: " + config_error;
      }
      return false;
    }

    mdd::server::RuntimeConfig runtime_config = mdd::server::BuildRuntimeConfig(config_proto);

    // Multi-instrument scenarios replicate the first configured instrument
    // instead of requiring hundreds of copy-pasted JSON blocks.
    std::string synthetic_error;
    if (!mdd::server::ExpandSyntheticInstruments(options.synthetic_instruments, &runtime_config,
                                                 &synthetic_error)) {
      if (error != nullptr) {
        *error = "synthetic config error: " + synthetic_error;
      }
      return false;
    }

    if (instruments != nullptr && instruments->empty()) {
      for (const auto& instrument : runtime_config.instruments) {
        instruments->push_back(instrument.instrument_id);
      }
    }

    mdd::server::ServiceOptions service_options;
    service_options.server_build_id = "mdd_loadtest_inprocess";
    service_options.queue_limit_per_instrument = options.queue_limit_per_instrument;
    service_options.drop_every_n = options.drop_every_n;
    service_options.measure_payload = options.measure_fanout;
    if (options.measure_fanout) {
      if (instruments->size() != 1 || runtime_config.instruments.size() != 1 ||
          instruments->front() != runtime_config.instruments.front().instrument_id) {
        if (error) *error = "--measure_fanout needs exactly one matching source instrument";
        return false;
      }
      service_options.on_generated = [this](const mdd::Incremental& inc) {
        if (!window.Contains(inc.server_timestamp_ns())) return;
        if (!final_seq) initial_seq = inc.prev_seq();
        final_seq = inc.seq();
        if (inc.server_timestamp_ns() < inc.intended_timestamp_ns())
          ++source_anomalies;
        else
          source_delay.Record(inc.server_timestamp_ns() - inc.intended_timestamp_ns());
      };
    }

    service = std::make_unique<mdd::server::MarketDataServiceImpl>(runtime_config, options.seed,
                                                                   service_options);

    grpc::ServerBuilder builder;
    int port = 0;
    if (options.loopback) {
      builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    }
    builder.RegisterService(service.get());
    server = builder.BuildAndStart();
    if (!server || (options.loopback && !port)) {
      if (error != nullptr) {
        *error = "failed to start local server";
      }
      return false;
    }

    service->StartSimulation();

    grpc::ChannelArguments args;
    if (options.loopback) {
      channel = grpc::CreateChannel("127.0.0.1:" + std::to_string(port),
                                    grpc::InsecureChannelCredentials());
    } else {
      channel = server->InProcessChannel(args);
    }
    if (!channel) {
      if (error != nullptr) {
        *error = "failed to create in-process channel";
      }
      return false;
    }

    started = true;
    return true;
  }

  void Stop() {
    if (!started) {
      return;
    }
    if (service != nullptr) {
      service->StopSimulation();
    }
    if (server != nullptr) {
      server->Shutdown();
    }
    started = false;
  }

  ~InProcessHarness() { Stop(); }

  // Only active for the single-instrument fanout experiment. One producer,
  // observed after joining simulation threads, counts even discarded updates.
  ObservationWindow window;
  uint64_t initial_seq = 0, final_seq = 0;
  mdd::common::Histogram source_delay;
  uint64_t source_anomalies = 0;
  std::unique_ptr<mdd::server::MarketDataServiceImpl> service;
  std::unique_ptr<grpc::Server> server;
  std::shared_ptr<grpc::Channel> channel;
  bool started = false;
};

bool ParseArgs(int argc, char** argv, CliOptions* options, std::string* error) {
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    auto next = [&]() -> const char* {
      if (i + 1 >= argc) {
        if (error != nullptr) {
          *error = "missing value for " + arg;
        }
        return nullptr;
      }
      return argv[++i];
    };
    auto next_number = [&](auto* out) {
      const char* value = next();
      if (value == nullptr) {
        return false;
      }
      if (!mdd::common::ParseNumber(value, out)) {
        if (error != nullptr) {
          *error = "invalid numeric value for " + arg + ": " + value;
        }
        return false;
      }
      return true;
    };

    if (arg == "--host") {
      const char* value = next();
      if (value == nullptr) return false;
      options->host = value;
    } else if (arg == "--server_metrics_endpoint") {
      const char* value = next();
      if (value == nullptr) return false;
      options->server_metrics_endpoint = value;
    } else if (arg == "--clients") {
      if (!next_number(&options->clients)) return false;
    } else if (arg == "--duration_sec") {
      if (!next_number(&options->duration_sec)) return false;
    } else if (arg == "--warmup_sec") {
      if (!next_number(&options->warmup_sec)) return false;
    } else if (arg == "--depth") {
      if (!next_number(&options->depth)) return false;
    } else if (arg == "--incremental_processing_delay_ms") {
      if (!next_number(&options->incremental_processing_delay_ms)) return false;
    } else if (arg == "--snapshot_processing_delay_ms") {
      if (!next_number(&options->snapshot_processing_delay_ms)) return false;
    } else if (arg == "--snapshot_ns_per_level") {
      if (!next_number(&options->snapshot_ns_per_level)) return false;
    } else if (arg == "--stall_timeout_ms") {
      if (!next_number(&options->stall_timeout_ms)) return false;
    } else if (arg == "--slow_clients") {
      uint32_t n = 0;
      if (!next_number(&n)) return false;
      options->slow_clients = n;
    } else if (arg == "--conflate") {
      options->conflate = true;
    } else if (arg == "--max_ack_delay_ms") {
      if (!next_number(&options->max_ack_delay_ms)) return false;
    } else if (arg == "--max_inflight") {
      if (!next_number(&options->max_inflight)) return false;
    } else if (arg == "--loopback") {
      options->loopback = true;
    } else if (arg == "--measure_fanout") {
      options->measure_fanout = true;
    } else if (arg == "--instrument") {
      const char* value = next();
      if (value == nullptr) return false;
      options->instruments.emplace_back(value);
    } else if (arg == "--inprocess_config") {
      const char* value = next();
      if (value == nullptr) return false;
      options->inprocess_config = value;
    } else if (arg == "--synthetic_instruments") {
      if (!next_number(&options->synthetic_instruments)) return false;
    } else if (arg == "--seed") {
      if (!next_number(&options->seed)) return false;
    } else if (arg == "--drop_every_n") {
      if (!next_number(&options->drop_every_n)) return false;
    } else if (arg == "--queue_limit_per_instrument") {
      if (!next_number(&options->queue_limit_per_instrument)) return false;
    } else if (arg == "--verbose_logs") {
      options->verbose_logs = true;
    } else if (arg == "--help") {
      options->help = true;
      return true;
    } else {
      if (error != nullptr) {
        *error = "unknown arg: " + arg;
      }
      return false;
    }
  }

  if (!options->clients || !options->queue_limit_per_instrument ||
      options->slow_clients.value_or(0) > options->clients) {
    if (error)
      *error = "clients and queue limit must be positive, slow_clients cannot exceed clients";
    return false;
  }
  if (options->stall_timeout_ms &&
      (options->stall_timeout_ms <= 250 ||
       (options->inprocess_config.empty() && options->server_metrics_endpoint.empty()))) {
    if (error)
      *error =
          "--stall_timeout_ms needs a local source or --server_metrics_endpoint and a threshold "
          "above 250 ms";
    return false;
  }
  if (options->loopback && options->inprocess_config.empty()) {
    if (error) *error = "--loopback requires --inprocess_config";
    return false;
  }
  if (options->duration_sec == 0) {
    if (error != nullptr) {
      *error = "--duration_sec must be > 0";
    }
    return false;
  }

  if (options->synthetic_instruments > 0 && options->inprocess_config.empty()) {
    if (error != nullptr) {
      *error = "--synthetic_instruments requires --inprocess_config";
    }
    return false;
  }

  if (options->inprocess_config.empty() && options->instruments.empty()) {
    if (error != nullptr) {
      *error = "at least one --instrument is required when not using --inprocess_config";
    }
    return false;
  }

  return true;
}

void PrintUsage() {
  std::cerr << "Usage: mdd_loadtest [--host <host:port> | --inprocess_config <path>] "
            << "[options]\n"
            << "  --instrument <id>   repeatable, optional with --inprocess_config\n"
            << "  --synthetic_instruments <n>   replicate first config instrument n times\n"
            << "  --server_metrics_endpoint <http://host:port/metrics>\n"
            << "  --clients <n>\n"
            << "  --duration_sec <n>   measurement window (after warmup)\n"
            << "  --warmup_sec <n>     excluded from all measurements (default 1)\n"
            << "  --depth <n>\n"
            << "  --snapshot_processing_delay_ms <ms>  fixed extra delay on slow clients\n"
            << "  --snapshot_ns_per_level <ns>  extra delay per snapshot level on both sides\n"
            << "  --stall_timeout_ms <ms>  sample per-symbol progress (0 disables)\n"
            << "  --incremental_processing_delay_ms <ms>\n"
            << "  --slow_clients <n>  delay only the first n clients (default all)\n"
            << "  --conflate  allow contiguous queue-tail replacement on overflow\n"
            << "  --max_ack_delay_ms <ms>  batch receipts within a delivery window (default 0)\n"
            << "  --max_inflight <n>  unacknowledged data messages per stream (0 disables)\n"
            << "  --loopback   use localhost TCP for the embedded server\n"
            << "  --measure_fanout    measure book age and delivery windows for one local symbol\n"
            << "  --seed <n>\n"
            << "  --drop_every_n <n>\n"
            << "  --queue_limit_per_instrument <n>\n"
            << "  --verbose_logs\n"
            << "  --help\n";
}

struct HttpEndpoint {
  std::string host;
  std::string port;
  std::string path;
};

bool ParseHttpEndpoint(const std::string& endpoint, HttpEndpoint* parsed, std::string* error) {
  static constexpr const char* kPrefix = "http://";
  if (!endpoint.starts_with(kPrefix)) {
    if (error != nullptr) {
      *error = "server_metrics_endpoint must start with http://";
    }
    return false;
  }

  const std::string rest = endpoint.substr(std::char_traits<char>::length(kPrefix));
  const size_t slash_pos = rest.find('/');
  const std::string host_port = slash_pos == std::string::npos ? rest : rest.substr(0, slash_pos);
  const std::string path = slash_pos == std::string::npos ? "/metrics" : rest.substr(slash_pos);
  const size_t colon_pos = host_port.rfind(':');
  if (host_port.empty() || colon_pos == std::string::npos || colon_pos == 0 ||
      colon_pos + 1 >= host_port.size()) {
    if (error != nullptr) {
      *error = "server_metrics_endpoint must be formatted as http://host:port/path";
    }
    return false;
  }

  if (parsed != nullptr) {
    parsed->host = host_port.substr(0, colon_pos);
    parsed->port = host_port.substr(colon_pos + 1);
    parsed->path = path;
  }
  return true;
}

bool FetchHttpBody(const HttpEndpoint& endpoint, std::string* body, std::string* error,
                   std::chrono::milliseconds budget = std::chrono::milliseconds(1000)) {
  const auto deadline = std::chrono::steady_clock::now() + budget;
  auto ready = [&](int fd, short events) {
    while (true) {
      const auto left =
          std::chrono::ceil<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
      if (left.count() <= 0) return false;
      pollfd pfd{fd, events, 0};
      const int result = ::poll(&pfd, 1, static_cast<int>(left.count()));
      if (result < 0 && errno == EINTR) continue;
      return result > 0;
    }
  };
  if (body == nullptr) {
    if (error != nullptr) {
      *error = "internal error: null body pointer";
    }
    return false;
  }

  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;

  addrinfo* results = nullptr;
  const int rc = ::getaddrinfo(endpoint.host.c_str(), endpoint.port.c_str(), &hints, &results);
  if (rc != 0) {
    if (error != nullptr) {
      *error = std::string("getaddrinfo failed: ") + ::gai_strerror(rc);
    }
    return false;
  }

  int socket_fd = -1;
  for (addrinfo* address = results; address != nullptr; address = address->ai_next) {
    socket_fd = ::socket(address->ai_family, address->ai_socktype, address->ai_protocol);
    if (socket_fd < 0) {
      continue;
    }
    if (::fcntl(socket_fd, F_SETFL, O_NONBLOCK) == 0) {
      if (::connect(socket_fd, address->ai_addr, address->ai_addrlen) == 0) break;
      if (errno == EINPROGRESS && ready(socket_fd, POLLOUT)) {
        int status = 0;
        socklen_t size = sizeof(status);
        if (!::getsockopt(socket_fd, SOL_SOCKET, SO_ERROR, &status, &size) && !status) break;
      }
    }
    ::close(socket_fd);
    socket_fd = -1;
  }
  ::freeaddrinfo(results);

  if (socket_fd < 0) {
    if (error != nullptr) {
      *error = "failed to connect to metrics endpoint";
    }
    return false;
  }

  const std::string request = "GET " + endpoint.path + " HTTP/1.1\r\nHost: " + endpoint.host +
                              "\r\nConnection: close\r\n\r\n";

  size_t sent = 0;
  while (sent < request.size()) {
    if (!ready(socket_fd, POLLOUT)) {
      ::close(socket_fd);
      if (error) *error = "metrics write timed out";
      return false;
    }
    const ssize_t n = ::send(socket_fd, request.data() + sent, request.size() - sent, 0);
    if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
    if (n <= 0) {
      ::close(socket_fd);
      if (error != nullptr) {
        *error = "failed to send metrics request";
      }
      return false;
    }
    sent += static_cast<size_t>(n);
  }

  std::string response;
  char buffer[4096];
  while (true) {
    if (!ready(socket_fd, POLLIN) || response.size() > size_t{4} * 1024 * 1024) {
      ::close(socket_fd);
      if (error) *error = "metrics timeout or response too large";
      return false;
    }
    const ssize_t n = ::recv(socket_fd, buffer, sizeof(buffer), 0);
    if (n == 0) break;
    if (n < 0) {
      if (errno == EINTR || errno == EAGAIN) continue;
      ::close(socket_fd);
      if (error) *error = "metrics read failed";
      return false;
    }
    response.append(buffer, static_cast<size_t>(n));
  }
  ::close(socket_fd);

  if (response.empty()) {
    if (error != nullptr) {
      *error = "empty response from metrics endpoint";
    }
    return false;
  }

  if (!response.starts_with("HTTP/1.1 200") && !response.starts_with("HTTP/1.0 200")) {
    if (error != nullptr) {
      *error = "metrics endpoint returned non-200 response";
    }
    return false;
  }

  const size_t header_end = response.find("\r\n\r\n");
  if (header_end == std::string::npos) {
    if (error != nullptr) {
      *error = "invalid HTTP response";
    }
    return false;
  }

  *body = response.substr(header_end + 4);
  return true;
}

std::optional<uint64_t> ParsePrometheusValue(const std::string& metrics_text,
                                             const std::string& metric_name) {
  const std::string prefix = metric_name + " ";
  size_t start = 0;
  while (start < metrics_text.size()) {
    size_t end = metrics_text.find('\n', start);
    if (end == std::string::npos) {
      end = metrics_text.size();
    }
    const std::string line = metrics_text.substr(start, end - start);
    if (line.rfind(prefix, 0) == 0) {
      errno = 0;
      const char* value_str = line.c_str() + prefix.size();
      char* value_end = nullptr;
      const unsigned long long parsed = std::strtoull(value_str, &value_end, 10);
      if (errno == 0 && value_end != value_str) {
        return static_cast<uint64_t>(parsed);
      }
    }
    start = end + 1;
  }
  return std::nullopt;
}

std::optional<mdd::common::MetricsSnapshot> FetchMetricsSnapshotFromEndpoint(
    const std::string& endpoint, std::string* error) {
  HttpEndpoint parsed_endpoint;
  if (!ParseHttpEndpoint(endpoint, &parsed_endpoint, error)) {
    return std::nullopt;
  }

  std::string metrics_text;
  if (!FetchHttpBody(parsed_endpoint, &metrics_text, error)) {
    return std::nullopt;
  }

  mdd::common::MetricsSnapshot snapshot;
  if (const auto v = ParsePrometheusValue(metrics_text, "mdd_connected_clients")) {
    snapshot.connected_clients = *v;
  }
  if (const auto v = ParsePrometheusValue(metrics_text, "mdd_snapshots_total")) {
    snapshot.total_snapshots = *v;
  }
  if (const auto v = ParsePrometheusValue(metrics_text, "mdd_incrementals_total")) {
    snapshot.total_incrementals = *v;
  }
  if (const auto v = ParsePrometheusValue(metrics_text, "mdd_incremental_rate_per_sec")) {
    snapshot.incremental_rate_per_sec = *v;
  }
  if (const auto v = ParsePrometheusValue(metrics_text, "mdd_resyncs_total")) {
    snapshot.total_resyncs = *v;
  }
  if (const auto v = ParsePrometheusValue(metrics_text, "mdd_superseded_total")) {
    snapshot.total_superseded = *v;
  }
  if (const auto v = ParsePrometheusValue(metrics_text, "mdd_backpressure_drops_total")) {
    snapshot.total_backpressure_drops = *v;
  }
  if (const auto v = ParsePrometheusValue(metrics_text, "mdd_loss_simulated_drops_total")) {
    snapshot.total_loss_simulated_drops = *v;
  }
  if (const auto v = ParsePrometheusValue(metrics_text, "mdd_drops_total")) {
    snapshot.total_drops = *v;
  } else {
    snapshot.total_drops = snapshot.total_backpressure_drops + snapshot.total_loss_simulated_drops;
  }

  return snapshot;
}

struct LatencySummary {
  uint64_t p50 = 0;
  uint64_t p99 = 0;
  uint64_t p999 = 0;
  size_t samples = 0;
};

// Sorts in place; percentiles use the nearest-rank method.
LatencySummary Summarize(std::vector<uint64_t>* values) {
  LatencySummary summary;
  summary.samples = values->size();
  if (values->empty()) {
    return summary;
  }
  std::sort(values->begin(), values->end());
  const auto at = [&](double pct) {
    return (*values)[static_cast<size_t>(std::ceil(pct * static_cast<double>(values->size()))) - 1];
  };
  summary.p50 = at(0.50);
  summary.p99 = at(0.99);
  summary.p999 = at(0.999);
  return summary;
}

void UpdatePeak(std::atomic<uint64_t>* peak, uint64_t value) {
  uint64_t current = peak->load();
  while (value > current && !peak->compare_exchange_weak(current, value)) {
  }
}

// Written by exactly one session read thread while running; main reads only
// after Stop() joins that thread, so no lock is needed and the measurement
// path never contends across clients.
using mdd::common::Histogram;

struct Measurements {
  Histogram incrementals, snapshots, scheduling, callback, completed, snapshot_apply,
      incremental_apply;
  uint64_t merged = 0, folded = 0, anomalies = 0, levels = 0;

  size_t StorageBytes() const {
    return incrementals.StorageBytes() + snapshots.StorageBytes() + scheduling.StorageBytes() +
           callback.StorageBytes() + completed.StorageBytes() + snapshot_apply.StorageBytes() +
           incremental_apply.StorageBytes();
  }

  void Record(const mdd::client::Timing& t) {
    (t.snapshot ? snapshot_apply : incremental_apply).Record(t.apply_ns);
    levels += t.levels;
    if (t.span > 1) {
      ++merged;
      folded += t.span - 1;
    }
    if (!t.server_ns || t.applied_ns < t.server_ns) {
      ++anomalies;
      return;
    }
    (t.snapshot ? snapshots : incrementals).Record(t.applied_ns - t.server_ns);
    if (t.snapshot) return;
    callback.Record(t.callback_ns);
    if (!t.intended_ns) return;
    if (t.server_ns < t.intended_ns) {
      ++anomalies;
      return;
    }
    scheduling.Record(t.server_ns - t.intended_ns);
    if (t.completed_ns < t.applied_ns) {
      ++anomalies;
      return;
    }
    completed.Record(t.completed_ns - t.intended_ns);
  }
  void Merge(const Measurements& m) {
    incrementals.Merge(m.incrementals);
    snapshots.Merge(m.snapshots);
    scheduling.Merge(m.scheduling);
    callback.Merge(m.callback);
    completed.Merge(m.completed);
    snapshot_apply.Merge(m.snapshot_apply);
    incremental_apply.Merge(m.incremental_apply);
    merged += m.merged;
    folded += m.folded;
    anomalies += m.anomalies;
    levels += m.levels;
  }
};
struct SessionStats {
  std::vector<mdd::bench::Observation> trace;
  Measurements timings;
};

void PrintHistogram(const char* name, const Histogram& h) {
  std::cout << name << " samples=" << h.Samples();
  if (h.Samples())
    std::cout << " p50=" << h.Quantile(500) << " p99=" << h.Quantile(990)
              << " p999=" << h.Quantile(999) << " min=" << h.Min() << " max=" << h.Max()
              << " overflow_samples=" << h.Overflow();
  std::cout << "\n";
}

void PrintLatency(const char* name, std::vector<uint64_t>* values) {
  const auto s = Summarize(values);
  std::cout << name << " samples=" << s.samples;
  if (s.samples) std::cout << " p50=" << s.p50 << " p99=" << s.p99 << " p999=" << s.p999;
  std::cout << "\n";
}

void PrintFanout(const std::vector<SessionStats>& stats, uint64_t begin, uint64_t end,
                 uint64_t initial_seq, uint64_t final_seq) {
  mdd::bench::Fanout result(begin, end, initial_seq, final_seq);
  for (size_t i = 0; i < stats.size(); ++i) {
    const auto age = result.AddClient(stats[i].trace);
    std::cout << "book_age_ns client=" << i << " covered_ns=" << age.covered_ns
              << " unavailable_ns=" << (end - begin - age.covered_ns);
    if (age.covered_ns)
      std::cout << " mean="
                << static_cast<uint64_t>(age.area / static_cast<long double>(age.covered_ns))
                << " peak=" << age.peak_ns;
    std::cout << "\n";
  }
  auto spans = result.CompleteWindows();
  std::cout << "fanout generated=" << result.Generated() << " complete=" << spans.size()
            << " partial=" << result.Seen() - spans.size()
            << " unseen=" << result.Generated() - result.Seen() << "\n";
  PrintLatency("delivery_window_ns", &spans);
}

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGPIPE, SIG_IGN);
  CliOptions options;
  std::string parse_error;
  if (!ParseArgs(argc, argv, &options, &parse_error)) {
    if (!parse_error.empty()) {
      std::cerr << "error: " << parse_error << "\n";
    }
    PrintUsage();
    return 1;
  }
  if (options.max_ack_delay_ms && !options.max_inflight) {
    std::cerr << "--max_ack_delay_ms requires positive --max_inflight\n";
    return 1;
  }
  if (options.help) {
    PrintUsage();
    return 0;
  }

  std::ofstream null_log;
  if (!options.verbose_logs) {
    null_log.open("/dev/null");
    mdd::common::Logger::Instance().SetOutput(&null_log);
  } else {
    mdd::common::Logger::Instance().SetMinLevel(mdd::common::LogLevel::kDebug);
  }

  HttpEndpoint progress_endpoint;
  if (options.stall_timeout_ms && options.inprocess_config.empty() &&
      !ParseHttpEndpoint(options.server_metrics_endpoint, &progress_endpoint, &parse_error)) {
    std::cerr << "error: " << parse_error << "\n";
    return 1;
  }
  InProcessHarness inprocess;
  if (!options.inprocess_config.empty()) {
    std::string inprocess_error;
    if (!inprocess.Start(options, &options.instruments, &inprocess_error)) {
      std::cerr << "error: " << inprocess_error << "\n";
      return 1;
    }
  }

  if (options.instruments.empty()) {
    std::cerr << "error: no instruments available to subscribe\n";
    return 1;
  }

  if (options.measure_fanout && (!inprocess.service || options.instruments.size() != 1)) {
    std::cerr << "error: --measure_fanout requires one local instrument\n";
    return 1;
  }
  std::atomic<bool> collecting{false};
  std::atomic<uint64_t> resyncs{0};
  std::atomic<uint64_t> errors{0};
  std::atomic<uint64_t> connected{0};
  std::atomic<uint64_t> peak_connected{0};

  std::vector<SessionStats> session_stats(options.clients);
  const auto histogram_bytes = session_stats.front().timings.StorageBytes();
  std::vector<std::unique_ptr<mdd::client::ClientSession>> sessions;
  sessions.reserve(options.clients);

  for (uint32_t i = 0; i < options.clients; ++i) {
    mdd::client::ClientSessionOptions client_options;
    client_options.target = options.host;
    client_options.max_inflight = options.max_inflight;
    client_options.auto_reconnect = true;
    client_options.reconnect_delay_ms = 500;
    client_options.verbose = options.verbose_logs;
    client_options.conflate = options.conflate;
    client_options.max_ack_delay_ms = options.max_ack_delay_ms;
    if (i < options.slow_clients.value_or(options.clients)) {
      client_options.incremental_processing_delay_ms = options.incremental_processing_delay_ms;
      client_options.snapshot_processing_delay_ms = options.snapshot_processing_delay_ms;
      client_options.snapshot_ns_per_level = options.snapshot_ns_per_level;
    }
    if (inprocess.channel != nullptr) {
      client_options.channel_override = inprocess.channel;
      client_options.target = "inprocess";
    }

    auto session = std::make_unique<mdd::client::ClientSession>(client_options);

    SessionStats* stats = &session_stats[i];
    mdd::client::ClientSessionCallbacks callbacks;
    callbacks.on_resync_requested = [&](const std::string&) {
      if (collecting.load(std::memory_order_relaxed)) {
        resyncs.fetch_add(1, std::memory_order_relaxed);
      }
    };
    callbacks.on_error = [&](const std::string&) {
      if (collecting.load(std::memory_order_relaxed)) {
        errors.fetch_add(1, std::memory_order_relaxed);
      }
    };
    callbacks.on_connected = [&] {
      const uint64_t current = connected.fetch_add(1) + 1;
      UpdatePeak(&peak_connected, current);
    };
    callbacks.on_disconnected = [&, stats] {
      connected.fetch_sub(1);
      if (options.measure_fanout) stats->trace.push_back({mdd::common::NowNs(), 0, 0});
    };
    callbacks.on_timing = [&window = inprocess.window, stats,
                           trace = options.measure_fanout](const mdd::client::Timing& t) {
      // Snapshots and conflated batches refresh state but never count as
      // receiving every original event in the batch.
      if (trace)
        stats->trace.push_back({t.applied_ns, t.server_ns, t.snapshot || t.span > 1 ? 0 : t.seq});
      if (window.Contains(t.applied_ns)) stats->timings.Record(t);
    };
    session->SetCallbacks(std::move(callbacks));

    session->Start();
    for (const auto& instrument : options.instruments) {
      session->Subscribe(instrument, options.depth);
    }

    sessions.push_back(std::move(session));
  }

  if (options.warmup_sec > 0) {
    std::this_thread::sleep_for(std::chrono::seconds(options.warmup_sec));
  }

  // Baseline for server-side counters so warmup churn (connection storms,
  // initial snapshots) is excluded from the reported deltas.
  std::optional<mdd::common::MetricsSnapshot> baseline;
  if (!options.inprocess_config.empty()) {
    baseline = mdd::common::GlobalMetrics().Snapshot();
  } else if (!options.server_metrics_endpoint.empty()) {
    std::string metrics_error;
    baseline = FetchMetricsSnapshotFromEndpoint(options.server_metrics_endpoint, &metrics_error);
    if (!baseline.has_value()) {
      std::cerr << "warn: baseline metrics fetch failed: " << metrics_error << "\n";
    }
  }

  // Linux loopback counts include both directions, protocol overhead and any
  // unrelated local traffic on this host. They are not per-socket counters.
  const auto loopback_bytes = [&]() -> std::optional<uint64_t> {
    uint64_t bytes = 0;
    if (options.loopback && options.measure_fanout &&
        std::ifstream("/sys/class/net/lo/statistics/tx_bytes") >> bytes)
      return bytes;
    return std::nullopt;
  };
  const auto interface_before = loopback_bytes();
  const auto* payload = options.measure_fanout ? &inprocess.service->Payload() : nullptr;
  const auto snapshots_before = payload ? payload->snapshots.load() : 0;
  const auto other_before = payload ? payload->other.load() : 0;
  const auto cpu_before = std::clock();
  auto receipts = [&]() {
    uint64_t count = 0;
    for (const auto& session : sessions) count += session->ReceiptsWritten();
    return count;
  };
  const auto receipts_before = receipts();
  const auto begin_ns = mdd::common::NowNs();
  const auto duration_ns = uint64_t{options.duration_sec} * 1'000'000'000;
  const auto end_ns = begin_ns + duration_ns;
  inprocess.window.Start(begin_ns, duration_ns);
  collecting.store(true);
  const auto start = std::chrono::steady_clock::now();
  const auto deadline = start + std::chrono::seconds(options.duration_sec);
  std::map<std::string_view, uint64_t> observations;
  if (options.stall_timeout_ms) {
    while (std::chrono::steady_clock::now() < deadline) {
      std::optional<mdd::bench::RemoteProgress> remote;
      if (!inprocess.service) {
        std::string metrics;
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        if (!FetchHttpBody(progress_endpoint, &metrics, nullptr,
                           std::min(remaining, std::chrono::milliseconds(100))))
          metrics.clear();
        remote.emplace(metrics);
      }
      for (const auto& session : sessions) {
        for (const auto& id : options.instruments) {
          const auto reader = session->Progress(id);
          if (!reader.last_rx_ns) {
            ++observations["UNKNOWN"];
            continue;
          }
          const auto status =
              remote ? remote->Inspect(reader.client_id, id, reader.last_rx_ns,
                                       reader.callback_since_ns)
                     : inprocess.service->Inspect(reader.client_id, id, reader.last_rx_ns,
                                                  reader.callback_since_ns);
          ++observations[status.Diagnose(uint64_t{options.stall_timeout_ms} * 1'000'000)];
        }
      }
      std::this_thread::sleep_until(
          std::min(deadline, std::chrono::steady_clock::now() + std::chrono::milliseconds(50)));
    }
  } else
    std::this_thread::sleep_until(deadline);
  const auto end = std::chrono::steady_clock::now();
  collecting.store(false);
  const auto receipts_written = receipts() - receipts_before;
  const auto cpu_after = std::clock();
  const auto interface_after = loopback_bytes();
  const auto snapshot_bytes = payload ? payload->snapshots.load() - snapshots_before : 0;
  const auto other_bytes = payload ? payload->other.load() - other_before : 0;

  std::optional<mdd::common::MetricsSnapshot> final_metrics;
  if (!options.inprocess_config.empty()) {
    final_metrics = mdd::common::GlobalMetrics().Snapshot();
  } else if (!options.server_metrics_endpoint.empty()) {
    std::string metrics_error;
    final_metrics =
        FetchMetricsSnapshotFromEndpoint(options.server_metrics_endpoint, &metrics_error);
    if (!final_metrics.has_value()) {
      std::cerr << "warn: failed to fetch server metrics from " << options.server_metrics_endpoint
                << ": " << metrics_error << "\n";
    }
  }

  for (auto& session : sessions) {
    session->Stop();
  }
  inprocess.Stop();

  const double elapsed_sec = std::chrono::duration<double>(end - start).count();
  Measurements total;
  for (const auto& stats : session_stats) {
    if (stats.timings.StorageBytes() != histogram_bytes) {
      std::cerr << "latency storage changed during measurement\n";
      return 2;
    }
    total.Merge(stats.timings);
  }
  std::cout << "latency_storage bytes_per_client=" << histogram_bytes << "\n";
  const auto total_incrementals = total.incremental_apply.Samples();
  const double throughput = static_cast<double>(total_incrementals) / options.duration_sec;
  for (const auto& [state, count] : observations)
    std::cout << "liveness state=" << state << " samples=" << count << "\n";
  std::cout << "=== mdd_loadtest summary ===\n";
  const char* mode = options.loopback ? "loopback" : (inprocess.service ? "inprocess" : "remote");
  std::cout << "mode=" << mode << " max_inflight=" << options.max_inflight
            << " host=" << (inprocess.service ? "local" : options.host)
            << " clients=" << options.clients << " instruments=" << options.instruments.size()
            << " depth=" << options.depth << " warmup_sec=" << options.warmup_sec
            << " duration_sec=" << options.duration_sec << " slow_clients="
            << (options.incremental_processing_delay_ms || options.snapshot_processing_delay_ms ||
                        options.snapshot_ns_per_level
                    ? options.slow_clients.value_or(options.clients)
                    : 0)
            << " snapshot_processing_delay_ms=" << options.snapshot_processing_delay_ms
            << " snapshot_ns_per_level=" << options.snapshot_ns_per_level
            << " max_ack_delay_ms=" << options.max_ack_delay_ms << " conflate=" << options.conflate
            << " incremental_processing_delay_ms=" << options.incremental_processing_delay_ms
            << "\n";
  std::cout << "delivered_incrementals_per_sec=" << throughput
            << "  (sum across all clients; per-client rate = this / clients)\n";
  PrintHistogram("incremental_latency_ns", total.incrementals);
  PrintHistogram("snapshot_latency_ns", total.snapshots);
  PrintHistogram("applied_scheduling_delay_ns", total.scheduling);
  if (options.measure_fanout) PrintHistogram("source_scheduling_delay_ns", inprocess.source_delay);
  PrintHistogram("callback_ns", total.callback);
  PrintHistogram("scheduled_to_completed_ns", total.completed);
  PrintHistogram("snapshot_apply_ns", total.snapshot_apply);
  PrintHistogram("incremental_apply_ns", total.incremental_apply);
  std::cout << "recovery receipts=" << receipts_written << " conflated_frames=" << total.merged
            << " folded_events=" << total.folded
            << " clock_anomalies=" << (total.anomalies + inprocess.source_anomalies)
            << " snapshot_levels=" << total.levels << "\n";
  if (options.measure_fanout) {
    if (cpu_before == static_cast<std::clock_t>(-1) || cpu_after < cpu_before) {
      std::cerr << "invalid process CPU time\n";
      return 2;
    }
    const double cpu_ms = 1000.0 * static_cast<double>(cpu_after - cpu_before) / CLOCKS_PER_SEC;
    std::cout << "resources wall_ms=" << elapsed_sec * 1000.0 << " cpu_ms=" << cpu_ms
              << " snapshot_bytes=" << snapshot_bytes
              << " payload_bytes=" << snapshot_bytes + other_bytes;
    if (interface_before && interface_after && *interface_after >= *interface_before) {
      std::cout << " loopback_tx_bytes=" << *interface_after - *interface_before;
    }
    std::cout << "\n";
    try {
      if (inprocess.final_seq - inprocess.initial_seq !=
          inprocess.source_delay.Samples() + inprocess.source_anomalies)
        throw std::invalid_argument("inconsistent source window");
      PrintFanout(session_stats, begin_ns, end_ns, inprocess.initial_seq, inprocess.final_seq);
    } catch (const std::invalid_argument& ex) {
      std::cerr << "invalid measurement: " << ex.what() << "\n";
      return 2;
    }
  }
  std::cout << "client_counters delivered=" << total_incrementals << " resyncs=" << resyncs.load()
            << " errors=" << errors.load() << " peak_connected=" << peak_connected.load() << "\n";

  if (final_metrics.has_value()) {
    // .value() + local copies: cheap (a struct of counters) and keeps
    // bugprone-unchecked-optional-access satisfied across compiler versions.
    const mdd::common::MetricsSnapshot current = final_metrics.value();
    if (baseline.has_value()) {
      const mdd::common::MetricsSnapshot base = baseline.value();
      std::cout << "server_counters_delta backpressure_drops="
                << current.total_backpressure_drops - base.total_backpressure_drops
                << " superseded=" << current.total_superseded - base.total_superseded
                << " loss_simulated_drops="
                << current.total_loss_simulated_drops - base.total_loss_simulated_drops
                << " resyncs_served=" << current.total_resyncs - base.total_resyncs
                << " incrementals_enqueued=" << current.total_incrementals - base.total_incrementals
                << "\n";
    } else {
      std::cout << "server_counters_absolute backpressure_drops="
                << current.total_backpressure_drops
                << " loss_simulated_drops=" << current.total_loss_simulated_drops
                << " resyncs_served=" << current.total_resyncs
                << " incrementals_enqueued=" << current.total_incrementals
                << "  (no baseline; includes pre-run history)\n";
    }
    std::cout << "server_incremental_rate_per_sec=" << current.incremental_rate_per_sec << "\n";
  } else {
    std::cout << "server_counters=unavailable (remote mode without "
                 "--server_metrics_endpoint)\n";
  }

  return 0;
}
