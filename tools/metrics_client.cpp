#include "tools/metrics_client.h"

#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <charconv>
#include <cstdint>
#include <system_error>

namespace mdd::bench {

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
                   std::chrono::milliseconds budget) {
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

  if (!response.starts_with("HTTP/1.1 200 ") && !response.starts_with("HTTP/1.0 200 ")) {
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

namespace {
using Snapshot = common::MetricsSnapshot;
struct Counter {
  std::string_view label;
  uint64_t Snapshot::* field;
};

constexpr Counter kCounters[] = {
    {"mdd_incrementals_total", &Snapshot::total_incrementals},
    {"mdd_resyncs_total", &Snapshot::total_resyncs},
    {"mdd_superseded_total", &Snapshot::total_superseded},
    {"mdd_backpressure_drops_total", &Snapshot::total_backpressure_drops},
    {"mdd_loss_simulated_drops_total", &Snapshot::total_loss_simulated_drops},
};

bool ReadValue(std::string_view text, std::string_view name, uint64_t& value) {
  while (!text.empty()) {
    const auto end = text.find('\n');
    const auto line = text.substr(0, end);
    if (line.starts_with(name) && line.size() > name.size() && line[name.size()] == ' ') {
      const auto* last = line.data() + line.size();
      const auto result = std::from_chars(line.data() + name.size() + 1, last, value);
      return result.ec == std::errc{} && result.ptr == last;
    }
    if (end == std::string_view::npos) break;
    text.remove_prefix(end + 1);
  }
  return false;
}
}  // namespace

std::optional<common::MetricsSnapshot> ParseServerMetrics(std::string_view text) {
  Snapshot snapshot;
  for (const auto& counter : kCounters) {
    if (!ReadValue(text, counter.label, snapshot.*counter.field)) return std::nullopt;
  }
  if (!ReadValue(text, "mdd_incremental_rate_per_sec", snapshot.incremental_rate_per_sec))
    return std::nullopt;
  return snapshot;
}

bool CountersDecreased(const Snapshot& current, const Snapshot& base) {
  for (const auto& counter : kCounters) {
    if (current.*counter.field < base.*counter.field) return true;
  }
  return false;
}

}  // namespace mdd::bench
