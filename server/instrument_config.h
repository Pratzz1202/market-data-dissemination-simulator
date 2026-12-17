#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "mdd.pb.h"

namespace mdd::server {

// BuildRuntimeConfig resolves omitted fields in the wire configuration.
struct InstrumentRuntimeConfig {
  std::string instrument_id;
  std::string symbol;
  uint32_t publish_depth = 0;
  int64_t tick_size = 0;
  int64_t base_price = 0;
  uint32_t levels_per_side = 0;
  uint32_t updates_per_sec = 0;
  double volatility = 0.0;
  uint32_t burst_multiplier = 1;
  uint32_t burst_period_ms = 0;
  uint32_t burst_duty_ppm = 0;
  uint32_t checksum_every_n = 0;
  uint32_t checksum_depth = 0;
};

struct RuntimeConfig {
  std::vector<InstrumentRuntimeConfig> instruments;
  uint32_t default_updates_per_sec = 100;
  uint32_t reset_probability_ppm = 100;
  bool allow_crossed_books = false;
};

RuntimeConfig BuildRuntimeConfig(const mdd::InstrumentsConfig& config);

// Validate the last synthetic ladder before allocating the expanded configuration.
bool ExpandSyntheticInstruments(uint32_t synthetic_instruments, RuntimeConfig* config,
                                std::string* error);

}  // namespace mdd::server
