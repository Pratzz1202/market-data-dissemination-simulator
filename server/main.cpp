#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <memory>
#include <string>
#include <thread>

#include "common/config_loader.h"
#include "common/logging.h"
#include "common/metrics.h"
#include "common/parse.h"
#include "server/health_server.h"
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

  mdd::server::HealthHttpServer health_server([&service] {
    return mdd::common::GlobalMetrics().ToPrometheusText() + service.ProgressMetrics();
  });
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
