#include <poll.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <csignal>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "client/client_session.h"
#include "common/logging.h"
#include "common/parse.h"

namespace {

std::atomic<bool> g_stop{false};

void HandleSignal(int /*signal*/) { g_stop.store(true); }

// Installed without SA_RESTART so a Ctrl-C interrupts the blocking stdin read
// in interactive mode instead of hanging until the next Enter.
// Note: "= {}" rather than "{}" — clang-format 18 (Ubuntu CI) and 21 (macOS)
// disagree on brace-init spacing after an elaborated type specifier.
void InstallSignalHandlers() {
  std::signal(SIGPIPE, SIG_IGN);
  struct sigaction action = {};
  action.sa_handler = HandleSignal;
  sigemptyset(&action.sa_mask);
  action.sa_flags = 0;
  sigaction(SIGINT, &action, nullptr);
  sigaction(SIGTERM, &action, nullptr);
}

struct CliOptions {
  std::string host = "localhost:50051";
  std::vector<std::string> instruments;
  uint32_t depth = 10;
  bool auto_reconnect = true;
  uint32_t reconnect_delay_ms = 1000;
  uint32_t ping_interval_ms = 0;
  uint32_t read_timeout_ms = 5000;
  uint32_t connect_timeout_ms = 2000;
  uint32_t max_inflight = 0;
  uint32_t max_ack_delay_ms = 0;
  bool conflate = false;
  uint32_t duration_sec = 0;
  bool interactive = false;
  bool quiet = false;
  bool help = false;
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
    } else if (arg == "--subscribe") {
      const char* value = next();
      if (value == nullptr) return false;
      options->instruments.emplace_back(value);
    } else if (arg == "--depth") {
      if (!next_number(&options->depth)) return false;
    } else if (arg == "--no_reconnect") {
      options->auto_reconnect = false;
    } else if (arg == "--reconnect_delay_ms") {
      if (!next_number(&options->reconnect_delay_ms)) return false;
    } else if (arg == "--conflate") {
      options->conflate = true;
    } else if (arg == "--max_ack_delay_ms") {
      if (!next_number(&options->max_ack_delay_ms)) return false;
    } else if (arg == "--max_inflight") {
      if (!next_number(&options->max_inflight)) return false;
    } else if (arg == "--connect_timeout_ms") {
      if (!next_number(&options->connect_timeout_ms)) return false;
      if (!options->connect_timeout_ms) {
        *error = "--connect_timeout_ms must be positive";
        return false;
      }
    } else if (arg == "--read_timeout_ms") {
      if (!next_number(&options->read_timeout_ms)) return false;
    } else if (arg == "--ping_interval_ms") {
      if (!next_number(&options->ping_interval_ms)) return false;
    } else if (arg == "--duration_sec") {
      if (!next_number(&options->duration_sec)) return false;
    } else if (arg == "--interactive") {
      options->interactive = true;
    } else if (arg == "--quiet") {
      options->quiet = true;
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

  if (options->interactive && options->duration_sec > 0) {
    if (error != nullptr) {
      *error = "--interactive and --duration_sec are mutually exclusive";
    }
    return false;
  }

  if (options->instruments.empty() && !options->interactive) {
    if (error != nullptr) {
      *error = "at least one --subscribe instrument is required unless --interactive is set";
    }
    return false;
  }
  return true;
}

void PrintUsage() {
  std::cerr
      << "Usage: mdd_client --host <host:port> [options]\n"
      << "  --subscribe <instrument>   (repeatable)\n"
      << "  --depth <n>\n"
      << "  --duration_sec <n>\n"
      << "  --conflate  allow contiguous queue-tail replacement on overflow\n"
      << "  --max_ack_delay_ms <ms>  batch receipts within a delivery window (default 0)\n"
      << "  --max_inflight <n>        unacknowledged data messages per stream (0 disables)\n"
      << "  --connect_timeout_ms <n>  first hello deadline with --no_reconnect (default 2000)\n"
      << "  --read_timeout_ms <n>     idle stream timeout (default 5000, 0 disables)\n"
      << "  --ping_interval_ms <n>\n"
      << "  --interactive\n"
      << "  --no_reconnect\n"
      << "  --reconnect_delay_ms <n>\n"
      << "  --quiet                    suppress per-update logs\n"
      << "  --help\n";
}

void PrintInteractiveHelp() {
  std::cout << "Interactive commands:\n"
            << "  sub <instrument_id> [depth]\n"
            << "  unsub <instrument_id>\n"
            << "  ping\n"
            << "  show <instrument_id>\n"
            << "  help\n"
            << "  quit\n";
}

}  // namespace

int main(int argc, char** argv) {
  CliOptions options;
  std::string error;
  if (!ParseArgs(argc, argv, &options, &error)) {
    if (!error.empty()) {
      std::cerr << "error: " << error << "\n";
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

  InstallSignalHandlers();

  // The standalone client is a human-watched demo tool: per-update activity
  // is the point, so debug-level logging is on unless --quiet.
  if (!options.quiet) {
    mdd::common::Logger::Instance().SetMinLevel(mdd::common::LogLevel::kDebug);
  }

  mdd::client::ClientSessionOptions session_options;
  session_options.target = options.host;
  session_options.auto_reconnect = options.auto_reconnect;
  session_options.reconnect_delay_ms = options.reconnect_delay_ms;
  session_options.read_timeout_ms = options.read_timeout_ms;
  session_options.max_inflight = options.max_inflight;
  session_options.conflate = options.conflate;
  session_options.max_ack_delay_ms = options.max_ack_delay_ms;
  session_options.verbose = !options.quiet;

  mdd::client::ClientSession session(session_options);
  std::atomic<bool> failed{false};
  mdd::client::ClientSessionCallbacks callbacks;
  callbacks.on_error = [&](const std::string& code) {
    if (code == "PERSISTENT_CHECKSUM_MISMATCH" || code == "PERSISTENT_INVALID_SNAPSHOT" ||
        (!options.auto_reconnect && (code == "INVALID_SNAPSHOT_LIMIT" || code == "CONNECT_FAILED" ||
                                     code == "STREAM_FAILED" || code == "STREAM_ENDED"))) {
      if (!failed.exchange(true)) std::cerr << code << "\n";
      g_stop.store(true);
    }
  };
  session.SetCallbacks(std::move(callbacks));
  const auto hello_deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(options.connect_timeout_ms);
  session.Start();

  std::unordered_set<std::string> tracked_instruments;
  std::mutex tracked_mu;
  for (const auto& instrument : options.instruments) {
    session.Subscribe(instrument, options.depth);
    tracked_instruments.insert(instrument);
  }

  std::thread command_thread;
  if (options.interactive) {
    PrintInteractiveHelp();
    command_thread = std::thread([&] {
      std::string line;
      // A terminal session error must interrupt even a partial stdin line.
      while (!g_stop.load()) {
        pollfd in{STDIN_FILENO, POLLIN, 0};
        const auto rc = ::poll(&in, 1, 100);
        if (rc < 0 && errno != EINTR) break;
        if (rc <= 0) continue;
        char ch = 0;
        const auto n = ::read(STDIN_FILENO, &ch, 1);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        if (ch != '\n') {
          line += ch;
          continue;
        }
        std::istringstream iss(line);
        line.clear();
        std::string cmd;
        iss >> cmd;
        if (cmd.empty()) {
          continue;
        }

        if (cmd == "sub") {
          std::string instrument;
          uint32_t depth = options.depth;
          iss >> instrument;
          if (instrument.empty()) {
            std::cout << "usage: sub <instrument_id> [depth]\n";
            continue;
          }
          if (!(iss >> depth)) {
            depth = options.depth;
          }
          session.Subscribe(instrument, depth);
          std::lock_guard<std::mutex> lock(tracked_mu);
          tracked_instruments.insert(instrument);
        } else if (cmd == "unsub") {
          std::string instrument;
          iss >> instrument;
          if (instrument.empty()) {
            std::cout << "usage: unsub <instrument_id>\n";
            continue;
          }
          session.Unsubscribe(instrument);
        } else if (cmd == "ping") {
          session.Ping();
        } else if (cmd == "show") {
          std::string instrument;
          iss >> instrument;
          if (instrument.empty()) {
            std::cout << "usage: show <instrument_id>\n";
            continue;
          }
          const auto state = session.GetInstrumentState(instrument);
          if (!state.has_value()) {
            std::cout << "state not found for " << instrument << "\n";
            continue;
          }
          std::cout << "instrument=" << instrument
                    << " subscribed=" << (state->subscribed ? "true" : "false")
                    << " has_seq=" << (state->has_seq ? "true" : "false")
                    << " last_seq=" << state->last_seq << "\n";
          const uint32_t display_depth = state->depth > 0 ? state->depth : options.depth;
          const auto bids = state->book.TopBids(display_depth);
          auto asks = state->book.TopAsks(display_depth);
          std::reverse(asks.begin(), asks.end());
          std::cout << "  asks (" << asks.size() << "):";
          for (const auto& level : asks) {
            std::cout << " " << level.price << "x" << level.size;
          }
          std::cout << "\n  bids (" << bids.size() << "):";
          for (const auto& level : bids) {
            std::cout << " " << level.price << "x" << level.size;
          }
          std::cout << "\n";
        } else if (cmd == "help") {
          PrintInteractiveHelp();
        } else if (cmd == "quit") {
          g_stop.store(true);
          break;
        } else {
          std::cout << "unknown command: " << cmd << "\n";
        }
      }
      g_stop.store(true);
    });
  }

  const auto start = std::chrono::steady_clock::now();
  auto last_ping = start;

  while (!g_stop.load()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    if (!options.auto_reconnect && !session.ReceivedHello() &&
        std::chrono::steady_clock::now() >= hello_deadline) {
      if (!failed.exchange(true)) std::cerr << "CONNECT_TIMEOUT\n";
      g_stop.store(true);
      break;
    }

    if (options.duration_sec > 0) {
      const auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
          std::chrono::steady_clock::now() - start);
      if (elapsed.count() >= options.duration_sec) {
        break;
      }
    }

    if (options.ping_interval_ms > 0) {
      const auto now = std::chrono::steady_clock::now();
      const auto elapsed =
          std::chrono::duration_cast<std::chrono::milliseconds>(now - last_ping).count();
      if (elapsed >= options.ping_interval_ms) {
        session.Ping();
        last_ping = now;
      }
    }
  }

  if (command_thread.joinable()) {
    command_thread.join();
  }

  std::vector<std::string> instruments_for_dump;
  {
    std::lock_guard<std::mutex> lock(tracked_mu);
    instruments_for_dump.assign(tracked_instruments.begin(), tracked_instruments.end());
  }

  for (const auto& instrument : instruments_for_dump) {
    const auto state = session.GetInstrumentState(instrument);
    if (!state.has_value()) {
      continue;
    }
    mdd::common::Logger::Instance().Log("final_state",
                                        {{"instrument_id", instrument},
                                         {"subscribed", mdd::common::ToString(state->subscribed)},
                                         {"has_seq", mdd::common::ToString(state->has_seq)},
                                         {"last_seq", mdd::common::ToString(state->last_seq)}});
  }

  session.Stop();
  // A duration limit, EOF or signal can race the initial handshake.
  if (!options.auto_reconnect && !session.ReceivedHello() && !failed.load()) {
    std::cerr << "NO_SERVER_HELLO\n";
    return 2;
  }
  return failed.load() ? 2 : 0;
}
