#pragma once

#include <cmath>
#include <cstdlib>
#include <sstream>
#include <string>
#include <unordered_map>

#include "common/progress.h"

namespace mdd::bench {

// Parse one server scrape for all readers. Missing or malformed series
// leave attribution unknown. The server sends durations, never clock epochs.
class RemoteProgress {
 public:
  explicit RemoteProgress(const std::string& body) {
    std::istringstream input(body);
    std::string line;
    while (std::getline(input, line)) {
      if (!line.starts_with("mdd_")) continue;
      const auto split = line.rfind(' ');
      if (split == std::string::npos) continue;
      const auto* start = line.c_str() + split + 1;
      char* end = nullptr;
      const double value = std::strtod(start, &end);
      if (end != start && !*end && std::isfinite(value) && value >= 0)
        values_.emplace(line.substr(0, split), value);
    }
  }

  common::Progress Inspect(const std::string& client, const std::string& id, uint64_t last_rx,
                           uint64_t callback_since) const {
    common::Progress result;
    result.rx_age_ns = common::ElapsedNs(last_rx);
    result.callback_ns = common::ElapsedNs(callback_since);
    if (client.empty() || !last_rx) return result;
    const auto stream = "client_id=\"" + common::MetricLabel(client) + "\"";
    const auto symbol = "instrument=\"" + common::MetricLabel(id) + "\"";
    const auto loop = values_.find("mdd_instrument_loop_stall_seconds{" + symbol + "}");
    const auto idle = values_.find("mdd_instrument_idle{" + symbol + "}");
    const auto full = values_.find("mdd_delivery_window_full{" + stream + "}");
    const auto write = values_.find("mdd_write_seconds{" + stream + "}");
    const auto queue = values_.find("mdd_pending{" + stream + "," + symbol + "}");
    if (loop == values_.end() || idle == values_.end() || full == values_.end() ||
        write == values_.end() || queue == values_.end() || loop->second > 1e10 ||
        write->second > 1e10)
      return result;
    result.observed = true;
    result.loop_age_ns = static_cast<uint64_t>(loop->second * 1e9);
    result.write_ns = static_cast<uint64_t>(write->second * 1e9);
    result.idle = idle->second == 1;
    result.blocked = full->second == 1 || queue->second > 0;
    return result;
  }

 private:
  std::unordered_map<std::string, double> values_;
};
}  // namespace mdd::bench
