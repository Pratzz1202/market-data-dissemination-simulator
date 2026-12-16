#pragma once
#include <chrono>
#include <cstdint>
#include <stdexcept>

namespace mdd::common {

// Invert the integral of a two-rate arrival process. Event zero is due at
// start. Integer arithmetic retains fractional events across cycle boundaries.
class Schedule {
 public:
  static constexpr uint64_t kPpm = 1'000'000;
  static bool Valid(uint32_t rate, uint32_t multiplier, uint32_t period_ms, uint32_t duty_ppm) {
    if (!multiplier || uint64_t{rate} * multiplier > 1'000'000'000) return false;
    if (!period_ms && !duty_ppm) return multiplier == 1;
    return rate && period_ms && duty_ppm && duty_ppm < kPpm &&
           uint64_t{multiplier} * duty_ppm <= kPpm;
  }
  Schedule(uint32_t rate, uint32_t multiplier = 1, uint32_t period_ms = 0, uint32_t duty_ppm = 0)
      : rate_(rate),
        multiplier_(multiplier),
        period_ns_(uint64_t{period_ms} * 1'000'000),
        duty_(duty_ppm) {
    if (!Valid(rate, multiplier, period_ms, duty_ppm))
      throw std::invalid_argument("invalid burst schedule");
  }
  std::chrono::nanoseconds Offset(uint64_t index) const {
    using Ns = std::chrono::nanoseconds;
    if (!rate_) return Ns::max();
    using Wide = __uint128_t;
    const Wide work = Wide{index} * 1'000'000'000;
    Wide ns = work / rate_;
    if (multiplier_ > 1) {
      const Wide cycle = Wide{period_ns_} * rate_;
      const Wide phase = work % cycle;
      const Wide peak = cycle / kPpm * duty_ * multiplier_;
      ns = work / cycle * period_ns_;
      if (phase < peak)
        ns += phase / (rate_ * multiplier_);
      else {
        // With a zero baseline the peak occupies all of the cycle's work.
        ns += period_ns_ / kPpm * duty_ +
              (phase - peak) * (kPpm - duty_) / (rate_ * (kPpm - multiplier_ * duty_));
      }
    }
    return ns >= static_cast<Wide>(Ns::max().count()) ? Ns::max() : Ns(static_cast<int64_t>(ns));
  }

 private:
  uint64_t rate_, multiplier_, period_ns_, duty_;
};
}  // namespace mdd::common
