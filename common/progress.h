#pragma once
#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>

namespace mdd::common {
inline uint64_t MonotonicNs() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}
inline uint64_t ElapsedNs(uint64_t since) {
  const auto now = MonotonicNs();
  return since && now >= since ? now - since : 0;
}

inline std::string MetricLabel(std::string_view raw) {
  std::string label;
  for (char c : raw) {
    if (c == '\\' || c == '"') label += '\\';
    if (c == '\n')
      label += "\\n";
    else
      label += c;
  }
  return label;
}

// Durations are measured locally on each endpoint. Never compare the
// epochs of two machines' steady clocks. Missing evidence stays unknown.
struct Progress {
  uint64_t loop_age_ns = 0, rx_age_ns = 0, callback_ns = 0, write_ns = 0;
  bool blocked = false, idle = false, observed = false;

  std::string_view Diagnose(uint64_t timeout) const {
    if (!timeout) return "UNKNOWN";
    if (callback_ns >= timeout) return "CLIENT_CALLBACK_BLOCKED";
    if (!observed) return "UNKNOWN";
    if (loop_age_ns >= timeout) return "INSTRUMENT_STALL";
    if (write_ns >= timeout || (rx_age_ns >= timeout && blocked)) return "DOWNSTREAM_CONGESTION";
    if (rx_age_ns >= timeout) return "UNKNOWN";
    return idle ? "IDLE" : "ACTIVE";
  }
};
}  // namespace mdd::common
