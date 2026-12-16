#include "server/instrument_config.h"

#include <algorithm>
#include <cstdio>
#include <limits>
#include <utility>

namespace mdd::server {

RuntimeConfig BuildRuntimeConfig(const mdd::InstrumentsConfig& config) {
  RuntimeConfig runtime;
  runtime.default_updates_per_sec =
      config.default_updates_per_sec() == 0 ? 100 : config.default_updates_per_sec();
  runtime.reset_probability_ppm = config.reset_probability_ppm();
  runtime.allow_crossed_books = config.allow_crossed_books();

  runtime.instruments.reserve(config.instruments_size());
  for (const auto& instrument : config.instruments()) {
    InstrumentRuntimeConfig cfg;
    cfg.instrument_id = instrument.instrument_id();
    cfg.symbol = instrument.symbol().empty() ? instrument.instrument_id() : instrument.symbol();
    cfg.publish_depth = instrument.publish_depth();
    cfg.tick_size = instrument.tick_size();
    cfg.base_price = instrument.base_price();
    cfg.levels_per_side = instrument.levels_per_side() == 0 ? instrument.publish_depth() * 2
                                                            : instrument.levels_per_side();
    cfg.updates_per_sec = instrument.has_updates_per_sec() ? instrument.updates_per_sec()
                                                           : runtime.default_updates_per_sec;
    cfg.burst_multiplier = instrument.has_burst_multiplier() ? instrument.burst_multiplier() : 1;
    cfg.burst_period_ms = instrument.burst_period_ms();
    cfg.burst_duty_ppm = instrument.burst_duty_ppm();
    cfg.checksum_every_n = instrument.checksum_every_n();
    cfg.checksum_depth = instrument.checksum_depth();
    cfg.volatility = instrument.has_volatility() ? instrument.volatility() : 0.05;
    runtime.instruments.push_back(cfg);
  }

  return runtime;
}

bool ExpandSyntheticInstruments(uint32_t synthetic_instruments, RuntimeConfig* config,
                                std::string* error) {
  if (synthetic_instruments == 0) {
    return true;
  }
  if (config == nullptr || config->instruments.empty()) {
    if (error != nullptr) {
      *error = "cannot expand synthetic instruments from an empty config";
    }
    return false;
  }
  const InstrumentRuntimeConfig prototype = config->instruments.front();
  const uint32_t levels = std::max<uint32_t>(prototype.levels_per_side, 4);
  constexpr int64_t kMaxPrice = std::numeric_limits<int64_t>::max();
  if (prototype.tick_size <= 0 || prototype.base_price <= 0 ||
      prototype.tick_size > (kMaxPrice - prototype.base_price) / static_cast<int64_t>(levels)) {
    if (error != nullptr) {
      *error = "invalid prototype instrument price ladder for synthetic expansion";
    }
    return false;
  }

  const int64_t max_base_price = kMaxPrice - static_cast<int64_t>(levels) * prototype.tick_size;
  const int64_t max_offset = max_base_price - prototype.base_price;
  constexpr int64_t kStride = 100;
  const uint64_t max_index = static_cast<uint64_t>(max_offset / kStride);
  if (static_cast<uint64_t>(synthetic_instruments - 1) > max_index) {
    if (error != nullptr) {
      *error = "synthetic instrument price ladder exceeds int64 range";
    }
    return false;
  }

  std::vector<InstrumentRuntimeConfig> expanded;
  expanded.reserve(synthetic_instruments);
  for (uint32_t i = 0; i < synthetic_instruments; ++i) {
    InstrumentRuntimeConfig instrument = prototype;
    char suffix[16];
    std::snprintf(suffix, sizeof(suffix), "-%03u", i + 1);
    instrument.instrument_id = prototype.instrument_id + suffix;
    instrument.symbol = prototype.symbol + suffix;
    instrument.base_price = prototype.base_price + static_cast<int64_t>(i) * kStride;
    expanded.push_back(std::move(instrument));
  }
  config->instruments = std::move(expanded);
  return true;
}

std::unordered_map<std::string, InstrumentRuntimeConfig> BuildInstrumentIndex(
    const RuntimeConfig& config) {
  std::unordered_map<std::string, InstrumentRuntimeConfig> index;
  index.reserve(config.instruments.size());
  for (const auto& instrument : config.instruments) {
    index[instrument.instrument_id] = instrument;
  }
  return index;
}

}  // namespace mdd::server
