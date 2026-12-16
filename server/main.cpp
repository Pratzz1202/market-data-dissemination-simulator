#include <arpa/inet.h>
#include <grpcpp/grpcpp.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstring>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include "common/config_loader.h"
#include "common/logging.h"
#include "common/metrics.h"
#include "common/parse.h"
#include "server/instrument_config.h"
#include "server/market_data_service.h"

namespace {

std::atomic<bool> g_shutdown_requested{false};

void HandleSignal(int /*signal*/) { g_shutdown_requested.store(true); }

struct CliOptions {
  std::string config_path;
  std::string address = "0.0.0.0:50051";
  uint64_t seed = 123;
  size_t queue_limit_per_instrument = 256;
  uint32_t drop_every_n = 0;
  uint16_t health_port = 0;
  std::string record_path;
  std::string server_build_id = "mdd_server_1.0";
  std::string log_level = "info";
  bool help = false;
};

class HealthHttpServer {
 public:
  HealthHttpServer() = default;
  ~HealthHttpServer() { Stop(); }

  bool Start(uint16_t port, std::string* error) {
    if (running_.exchange(true)) {
      return true;
    }

    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
      running_.store(false);
      if (error != nullptr) {
        *error = "failed to create health socket";
      }
      return false;
    }

    const int one = 1;
    (void)::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
      if (error != nullptr) {
        *error = "failed to bind health endpoint on port " + std::to_string(port);
      }
      ::close(fd);
      running_.store(false);
      return false;
    }

    if (::listen(fd, 64) < 0) {
      if (error != nullptr) {
        *error = "failed to listen on health endpoint";
      }
      ::close(fd);
      running_.store(false);
      return false;
    }

    listen_fd_.store(fd);
    thread_ = std::thread([this] { RunLoop(); });
    return true;
  }

  void Stop() {
    if (!running_.exchange(false)) {
      return;
    }
    const int fd = listen_fd_.exchange(-1);
    if (fd >= 0) {
      ::shutdown(fd, SHUT_RDWR);
      ::close(fd);
    }
    if (thread_.joinable()) {
      thread_.join();
    }
  }

 private:
  static bool SendAll(int fd, std::string_view data) {
    size_t sent = 0;
    while (sent < data.size()) {
      const ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, 0);
      if (n < 0) {
        if (errno == EINTR) continue;
        return false;
      }
      if (n == 0) return false;
      sent += static_cast<size_t>(n);
    }
    return true;
  }

  static void WriteResponse(int fd, int status_code, const std::string& status_text,
                            const std::string& body,
                            const std::string& content_type = "text/plain") {
    const std::string response = "HTTP/1.1 " + std::to_string(status_code) + " " + status_text +
                                 "\r\nContent-Type: " + content_type +
                                 "\r\nContent-Length: " + std::to_string(body.size()) +
                                 "\r\nConnection: close\r\n\r\n" + body;
    (void)SendAll(fd, response);
  }

  static void HandleRequest(int fd, const std::string& request) {
    const size_t line_end = request.find_first_of("\r\n");
    const std::string_view line = line_end == std::string::npos
                                      ? std::string_view(request)
                                      : std::string_view(request).substr(0, line_end);
    const size_t first_space = line.find(' ');
    const size_t second_space = first_space == std::string_view::npos
                                    ? std::string_view::npos
                                    : line.find(' ', first_space + 1);
    if (first_space == std::string_view::npos || second_space == std::string_view::npos) {
      WriteResponse(fd, 400, "Bad Request", "bad request\n");
      return;
    }
    const std::string_view method = line.substr(0, first_space);
    std::string_view target = line.substr(first_space + 1, second_space - first_space - 1);
    const size_t query = target.find('?');
    if (query != std::string_view::npos) {
      target = target.substr(0, query);
    }
    if (method == "GET" && (target == "/healthz" || target == "/readyz")) {
      WriteResponse(fd, 200, "OK", "ok\n");
      return;
    }
    if (method == "GET" && target == "/metrics") {
      WriteResponse(fd, 200, "OK", mdd::common::GlobalMetrics().ToPrometheusText(),
                    "text/plain; version=0.0.4; charset=utf-8");
      return;
    }
    WriteResponse(fd, 404, "Not Found", "not found\n");
  }

  void RunLoop() {
    while (running_.load()) {
      const int fd = listen_fd_.load();
      if (fd < 0) {
        break;
      }
      sockaddr_in client_addr{};
      socklen_t client_len = sizeof(client_addr);
      const int client_fd = ::accept(fd, reinterpret_cast<sockaddr*>(&client_addr), &client_len);
      if (client_fd < 0) {
        if (errno == EINTR) {
          continue;
        }
        if (!running_.load()) {
          break;
        }
        continue;
      }

      timeval timeout{};
      timeout.tv_sec = 1;
      timeout.tv_usec = 0;
      if (::setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) < 0 ||
          ::setsockopt(client_fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) < 0) {
        mdd::common::Logger::Instance().Log("health_socket_option_failed",
                                            {{"errno", mdd::common::ToString(errno)}});
        ::close(client_fd);
        continue;
      }

      char buffer[2048];
      ssize_t received = -1;
      do {
        received = ::recv(client_fd, buffer, sizeof(buffer) - 1, 0);
      } while (received < 0 && errno == EINTR);
      if (received > 0) {
        buffer[received] = '\0';
        HandleRequest(client_fd, std::string(buffer));
      }
      ::close(client_fd);
    }
  }

  std::atomic<bool> running_{false};
  std::atomic<int> listen_fd_{-1};
  std::thread thread_;
};

bool ParseArgs(int argc, char** argv, CliOptions* options, std::string* error) {
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    auto require_value = [&](const std::string& flag) -> const char* {
      if (i + 1 >= argc) {
        if (error != nullptr) {
          *error = "missing value for " + flag;
        }
        return nullptr;
      }
      return argv[++i];
    };
    auto require_number = [&](auto* out) {
      const char* value = require_value(arg);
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

    if (arg == "--config") {
      const char* value = require_value(arg);
      if (value == nullptr) return false;
      options->config_path = value;
    } else if (arg == "--address") {
      const char* value = require_value(arg);
      if (value == nullptr) return false;
      options->address = value;
    } else if (arg == "--seed") {
      if (!require_number(&options->seed)) return false;
    } else if (arg == "--queue_limit_per_instrument") {
      if (!require_number(&options->queue_limit_per_instrument)) return false;
    } else if (arg == "--drop_every_n") {
      if (!require_number(&options->drop_every_n)) return false;
    } else if (arg == "--health_port") {
      if (!require_number(&options->health_port)) return false;
    } else if (arg == "--record_path") {
      const char* value = require_value(arg);
      if (value == nullptr) return false;
      options->record_path = value;
    } else if (arg == "--server_build_id") {
      const char* value = require_value(arg);
      if (value == nullptr) return false;
      options->server_build_id = value;
    } else if (arg == "--log_level") {
      const char* value = require_value(arg);
      if (value == nullptr) return false;
      options->log_level = value;
      if (options->log_level != "info" && options->log_level != "debug") {
        if (error != nullptr) {
          *error = "--log_level must be info or debug";
        }
        return false;
      }
    } else if (arg == "--help") {
      options->help = true;
      return true;
    } else {
      if (error != nullptr) {
        *error = "unknown argument: " + arg;
      }
      return false;
    }
  }

  if (options->queue_limit_per_instrument == 0) {
    if (error != nullptr) *error = "queue limit must be positive";
    return false;
  }
  if (options->config_path.empty()) {
    if (error != nullptr) {
      *error = "--config is required";
    }
    return false;
  }

  return true;
}

void PrintUsage() {
  std::cerr << "Usage: mdd_server --config <instruments.json> [options]\n"
            << "  --address <host:port>\n"
            << "  --seed <uint64>\n"
            << "  --queue_limit_per_instrument <count>\n"
            << "  --drop_every_n <n>\n"
            << "  --health_port <port>\n"
            << "  --record_path <file>\n"
            << "  --server_build_id <id>\n"
            << "  --log_level <info|debug>   debug adds per-update logs\n"
            << "  --help\n";
}

}  // namespace

int main(int argc, char** argv) {
  CliOptions options;
  std::string parse_error;
  if (!ParseArgs(argc, argv, &options, &parse_error)) {
    if (!parse_error.empty()) {
      std::cerr << "error: " << parse_error << "\n";
    }
    PrintUsage();
    return 1;
  }
  if (options.help) {
    PrintUsage();
    return 0;
  }

  if (options.log_level == "debug") {
    mdd::common::Logger::Instance().SetMinLevel(mdd::common::LogLevel::kDebug);
  }

  mdd::InstrumentsConfig config_proto;
  std::string config_error;
  if (!mdd::common::LoadConfigFromJson(options.config_path, &config_proto, &config_error)) {
    std::cerr << "config error: " << config_error << "\n";
    return 1;
  }

  mdd::server::RuntimeConfig runtime_config = mdd::server::BuildRuntimeConfig(config_proto);

  mdd::server::ServiceOptions service_options;
  service_options.queue_limit_per_instrument = options.queue_limit_per_instrument;
  service_options.drop_every_n = options.drop_every_n;
  service_options.record_path = options.record_path;
  service_options.server_build_id = options.server_build_id;

  mdd::server::MarketDataServiceImpl service(runtime_config, options.seed, service_options);

  grpc::ServerBuilder builder;
  builder.AddListeningPort(options.address, grpc::InsecureServerCredentials());
  builder.RegisterService(&service);

  std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
  if (!server) {
    std::cerr << "failed to start grpc server\n";
    return 1;
  }

  std::signal(SIGPIPE, SIG_IGN);
  std::signal(SIGINT, HandleSignal);
  std::signal(SIGTERM, HandleSignal);

  HealthHttpServer health_server;
  if (options.health_port > 0) {
    std::string health_error;
    if (!health_server.Start(options.health_port, &health_error)) {
      std::cerr << "health endpoint error: " << health_error << "\n";
      server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(2));
      return 1;
    }
  }

  mdd::common::Logger::Instance().Log(
      "server_start", {{"config_path", options.config_path},
                       {"seed", mdd::common::ToString(options.seed)},
                       {"address", options.address},
                       {"health_port", mdd::common::ToString(options.health_port)},
                       {"drop_every_n", mdd::common::ToString(options.drop_every_n)},
                       {"log_level", options.log_level}});

  service.StartSimulation();

  while (!g_shutdown_requested.load()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }

  mdd::common::Logger::Instance().Log("server_shutdown_requested", {});
  const bool recorded = service.StopSimulation();
  health_server.Stop();
  server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(2));
  if (!recorded) {
    std::cerr << "error: failed to finalize recording\n";
    return 1;
  }
  return 0;
}
