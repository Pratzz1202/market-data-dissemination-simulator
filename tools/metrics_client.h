#pragma once

#include <chrono>
#include <optional>
#include <string>
#include <string_view>

#include "common/metrics.h"

namespace mdd::bench {

struct HttpEndpoint {
  std::string host;
  std::string port;
  std::string path;
};

bool ParseHttpEndpoint(const std::string& endpoint, HttpEndpoint* parsed, std::string* error);
bool FetchHttpBody(const HttpEndpoint& endpoint, std::string* body, std::string* error,
                   std::chrono::milliseconds budget = std::chrono::milliseconds(1000));
std::optional<common::MetricsSnapshot> ParseServerMetrics(std::string_view text);
bool CountersDecreased(const common::MetricsSnapshot& current, const common::MetricsSnapshot& base);

}  // namespace mdd::bench
