#pragma once

#include <cstdint>
#include <mutex>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

#include "mdd.pb.h"
#include "server/instrument_config.h"
#include "server/order_book.h"

namespace mdd::server {

class Simulator {
 public:
  Simulator(RuntimeConfig config, uint64_t seed);

  bool HasInstrument(const std::string& instrument_id) const;
  std::vector<std::string> InstrumentIds() const;

  uint32_t UpdatesPerSec(const std::string& instrument_id) const;
  uint64_t CurrentSeq(const std::string& instrument_id) const;

  mdd::Incremental GenerateIncremental(const std::string& instrument_id,
                                       uint64_t due_steady_ns = 0);

  mdd::Watermark BuildWatermark(const std::string& instrument_id) const;

  // Stream full depth so a removal cannot expose an unreported level.
  // A nonzero override is for display only.
  mdd::Snapshot BuildSnapshot(const std::string& instrument_id, uint32_t depth_override = 0,
                              bool is_reset = false, const std::string& reason = "") const;

  bool ShouldEmitReset(const std::string& instrument_id);

 private:
  struct InstrumentState {
    InstrumentRuntimeConfig config;
    OrderBook book;
    uint64_t seq = 0;
    int64_t mid_price = 0;
    mutable std::mt19937_64 rng;
    mutable std::mutex mu;
  };

  static int64_t ClampPositive(int64_t value, int64_t fallback);
  BookUpdate GenerateBookUpdate(InstrumentState* state);
  static void SeedInitialBook(InstrumentState* state);

  const InstrumentState* FindState(const std::string& instrument_id) const;
  InstrumentState* FindState(const std::string& instrument_id);

  RuntimeConfig config_;
  // Keys and entries are immutable after construction; only the per-entry
  // state behind each InstrumentState::mu mutates.
  std::unordered_map<std::string, InstrumentState> states_;
};

}  // namespace mdd::server
