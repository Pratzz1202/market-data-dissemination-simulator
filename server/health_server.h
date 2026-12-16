#pragma once

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <functional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include "common/logging.h"

namespace mdd::server {

class HealthHttpServer {
 public:
  using MetricsProvider = std::function<std::string()>;

  static constexpr size_t kMaxRequestBytes = 4096;
  static constexpr int kRequestTimeoutMs = 1000;

  explicit HealthHttpServer(MetricsProvider metrics_provider = {})
      : metrics_provider_(std::move(metrics_provider)) {}
  ~HealthHttpServer() { Stop(); }

  HealthHttpServer(const HealthHttpServer&) = delete;
  HealthHttpServer& operator=(const HealthHttpServer&) = delete;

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

  static bool ServeClient(int client_fd, const MetricsProvider& metrics_provider) {
    timeval timeout{};
    timeout.tv_sec = kRequestTimeoutMs / 1000;
    timeout.tv_usec = (kRequestTimeoutMs % 1000) * 1000;
    if (::setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) < 0 ||
        ::setsockopt(client_fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) < 0) {
      mdd::common::Logger::Instance().Log("health_socket_option_failed",
                                          {{"errno", mdd::common::ToString(errno)}});
      return false;
    }

    std::string request;
    const ReadStatus read_status = ReadRequestLine(client_fd, &request);
    switch (read_status) {
      case ReadStatus::kOk:
        HandleRequest(client_fd, request, metrics_provider);
        return true;
      case ReadStatus::kEmptyEof:
        return false;
      case ReadStatus::kIncompleteOrTimeout:
        WriteResponse(client_fd, 400, "Bad Request", "incomplete request line\n");
        return false;
      case ReadStatus::kTooLarge:
        WriteResponse(client_fd, 431, "Request Header Fields Too Large", "request too large\n");
        return false;
    }
    return false;
  }

 private:
  enum class ReadStatus { kOk, kEmptyEof, kIncompleteOrTimeout, kTooLarge };

  static ReadStatus ReadRequestLine(int fd, std::string* request) {
    request->clear();
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(kRequestTimeoutMs);
    char chunk[512];
    while (request->size() < kMaxRequestBytes) {
      const auto now = std::chrono::steady_clock::now();
      if (now >= deadline) {
        return ReadStatus::kIncompleteOrTimeout;
      }
      const auto remaining_ms =
          std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
      const int poll_timeout_ms = static_cast<int>(std::max<int64_t>(1, remaining_ms));
      pollfd pfd{};
      pfd.fd = fd;
      pfd.events = POLLIN;
      const int ready = ::poll(&pfd, 1, poll_timeout_ms);
      if (ready < 0) {
        if (errno == EINTR) continue;
        return ReadStatus::kIncompleteOrTimeout;
      }
      if (ready == 0) {
        return ReadStatus::kIncompleteOrTimeout;
      }

      const size_t to_read = std::min(sizeof(chunk), kMaxRequestBytes - request->size());
      const ssize_t received = ::recv(fd, chunk, to_read, 0);
      if (received < 0) {
        if (errno == EINTR) continue;
        return ReadStatus::kIncompleteOrTimeout;
      }
      if (received == 0) {
        return request->empty() ? ReadStatus::kEmptyEof : ReadStatus::kIncompleteOrTimeout;
      }
      request->append(chunk, static_cast<size_t>(received));
      if (request->find('\n') != std::string::npos) {
        return ReadStatus::kOk;
      }
    }
    return ReadStatus::kTooLarge;
  }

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

  static void HandleRequest(int fd, const std::string& request,
                            const MetricsProvider& metrics_provider) {
    const size_t lf_pos = request.find('\n');
    if (lf_pos == std::string::npos) {
      WriteResponse(fd, 400, "Bad Request", "bad request\n");
      return;
    }
    std::string_view line = std::string_view(request).substr(0, lf_pos);
    if (!line.empty() && line.back() == '\r') {
      line.remove_suffix(1);
    }

    const size_t first_space = line.find(' ');
    const size_t second_space = first_space == std::string_view::npos
                                    ? std::string_view::npos
                                    : line.find(' ', first_space + 1);
    if (first_space == std::string_view::npos || second_space == std::string_view::npos ||
        second_space + 1 >= line.size()) {
      WriteResponse(fd, 400, "Bad Request", "bad request\n");
      return;
    }

    const std::string_view method = line.substr(0, first_space);
    std::string_view target = line.substr(first_space + 1, second_space - first_space - 1);
    const std::string_view version = line.substr(second_space + 1);
    if (version.rfind("HTTP/", 0) != 0 || version.find(' ') != std::string_view::npos) {
      WriteResponse(fd, 400, "Bad Request", "bad request\n");
      return;
    }

    const size_t query = target.find('?');
    if (query != std::string_view::npos) {
      target = target.substr(0, query);
    }
    if (method == "GET" && (target == "/healthz" || target == "/readyz")) {
      WriteResponse(fd, 200, "OK", "ok\n");
      return;
    }
    if (method == "GET" && target == "/metrics") {
      const std::string metrics_text = metrics_provider ? metrics_provider() : std::string{};
      WriteResponse(fd, 200, "OK", metrics_text, "text/plain; version=0.0.4; charset=utf-8");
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
        if (errno == EINTR) continue;
        if (!running_.load()) break;
        continue;
      }
      (void)ServeClient(client_fd, metrics_provider_);
      ::close(client_fd);
    }
  }

  MetricsProvider metrics_provider_;
  std::atomic<bool> running_{false};
  std::atomic<int> listen_fd_{-1};
  std::thread thread_;
};

}  // namespace mdd::server
