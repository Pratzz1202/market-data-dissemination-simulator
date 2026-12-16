#include "server/simulator.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <stdexcept>

#include "common/crc32c.h"
#include "common/logging.h"
#include "common/progress.h"
#include "common/schedule.h"

namespace mdd::server {

namespace {

template <typename Map>
int64_t PickPriceFromMap(const Map& levels, std::mt19937_64* rng) {
  if (levels.empty()) {
    return 0;
  }
  std::uniform_int_distribution<size_t> index_dist(0, levels.size() - 1);
  const auto pick = index_dist(*rng);
  size_t idx = 0;
  for (const auto& [price, _] : levels) {
    if (idx == pick) {
      return price;
    }
    ++idx;
  }
  return levels.begin()->first;
}

}  // namespace

Simulator::Simulator(RuntimeConfig config, uint64_t seed) : config_(std::move(config)) {
  states_.reserve(config_.instruments.size());
  for (size_t i = 0; i < config_.instruments.size(); ++i) {
    const auto& cfg = config_.instruments[i];
    auto [it, inserted] = states_.try_emplace(cfg.instrument_id);
    if (!inserted) {
      throw std::runtime_error("duplicate instrument in config: " + cfg.instrument_id);
    }
    InstrumentState& state = it->second;
    const auto levels = std::max<uint32_t>(cfg.levels_per_side, 4);
    if (cfg.tick_size <= 0 || cfg.base_price <= 0 || !std::isfinite(cfg.volatility) ||
        cfg.volatility < 0 ||
        cfg.volatility > static_cast<double>(std::numeric_limits<int32_t>::max()) / 10.0 ||
        cfg.tick_size >
            (std::numeric_limits<int64_t>::max() - cfg.base_price) / static_cast<int64_t>(levels)) {
      throw std::invalid_argument("invalid simulator price range for " + cfg.instrument_id);
    }
    if (!common::Schedule::Valid(cfg.updates_per_sec, cfg.burst_multiplier, cfg.burst_period_ms,
                                 cfg.burst_duty_ppm) ||
        (!cfg.checksum_every_n != !cfg.checksum_depth))
      throw std::invalid_argument("invalid schedule or checksum configuration");
    state.config = cfg;
    state.mid_price = cfg.base_price;
    state.rng.seed(seed + static_cast<uint64_t>(i * 9973 + 1));
    SeedInitialBook(&state);
  }
}

const Simulator::InstrumentState* Simulator::FindState(const std::string& instrument_id) const {
  const auto it = states_.find(instrument_id);
  return it == states_.end() ? nullptr : &it->second;
}

Simulator::InstrumentState* Simulator::FindState(const std::string& instrument_id) {
  const auto it = states_.find(instrument_id);
  return it == states_.end() ? nullptr : &it->second;
}

bool Simulator::HasInstrument(const std::string& instrument_id) const {
  return FindState(instrument_id) != nullptr;
}

std::vector<std::string> Simulator::InstrumentIds() const {
  std::vector<std::string> ids;
  ids.reserve(states_.size());
  for (const auto& [instrument_id, _] : states_) {
    ids.push_back(instrument_id);
  }
  std::sort(ids.begin(), ids.end());
  return ids;
}

uint32_t Simulator::UpdatesPerSec(const std::string& instrument_id) const {
  const auto* state = FindState(instrument_id);
  if (state == nullptr) {
    return config_.default_updates_per_sec;
  }
  return state->config.updates_per_sec;
}

uint64_t Simulator::CurrentSeq(const std::string& instrument_id) const {
  const auto* state = FindState(instrument_id);
  if (state == nullptr) {
    return 0;
  }
  std::lock_guard<std::mutex> lock(state->mu);
  return state->seq;
}

int64_t Simulator::ClampPositive(int64_t value, int64_t fallback) {
  if (value <= 0) {
    return fallback <= 0 ? 1 : fallback;
  }
  return value;
}

void Simulator::SeedInitialBook(InstrumentState* state) {
  const int64_t tick = state->config.tick_size;
  const uint32_t levels = std::max<uint32_t>(state->config.levels_per_side, 4);
  for (uint32_t i = 0; i < levels; ++i) {
    const int64_t bid_price =
        ClampPositive(state->config.base_price - (static_cast<int64_t>(i) + 1) * tick, tick);
    const int64_t ask_price = state->config.base_price + (static_cast<int64_t>(i) + 1) * tick;

    BookUpdate bid{Side::kBid, UpdateType::kUpsert, bid_price,
                   500 + static_cast<int64_t>(levels - i) * 10};
    BookUpdate ask{Side::kAsk, UpdateType::kUpsert, ask_price,
                   500 + static_cast<int64_t>(levels - i) * 10};
    state->book.Apply(bid);
    state->book.Apply(ask);
  }
}

BookUpdate Simulator::GenerateBookUpdate(InstrumentState* state) {
  std::uniform_int_distribution<int> side_dist(0, 1);
  std::uniform_int_distribution<int> action_dist(0, 99);
  std::uniform_int_distribution<int64_t> size_dist(1, 2500);
  std::uniform_int_distribution<int> drift_dist(-1, 1);

  const bool is_bid = side_dist(state->rng) == 0;
  const Side side = is_bid ? Side::kBid : Side::kAsk;

  // Keep the reference price inside the representable range of the whole ladder.
  constexpr int64_t kMaxPrice = std::numeric_limits<int64_t>::max();
  const int64_t tick = state->config.tick_size;
  const uint32_t max_level = std::max<uint32_t>(state->config.levels_per_side, 4);
  const int64_t ceiling = kMaxPrice - static_cast<int64_t>(max_level) * tick;
  const double scaled_vol = std::max(0.0, state->config.volatility * 10.0);
  const int64_t base_step = static_cast<int64_t>(std::floor(scaled_vol));
  const double frac = scaled_vol - static_cast<double>(base_step);
  std::bernoulli_distribution extra_step_dist(frac);
  const int64_t step = base_step + (extra_step_dist(state->rng) ? 1 : 0);
  const int64_t direction = drift_dist(state->rng);
  if (step > 0 && direction > 0 && step <= (ceiling - state->mid_price) / tick) {
    state->mid_price += step * tick;
  } else if (step > 0 && direction < 0 && step <= (state->mid_price - 1) / tick) {
    state->mid_price -= step * tick;
  }

  const auto best_bid = state->book.BestBid();
  const auto best_ask = state->book.BestAsk();
  const bool bid_blocked = !config_.allow_crossed_books && best_ask && *best_ask <= 0;
  const bool ask_blocked = !config_.allow_crossed_books && best_bid && *best_bid > kMaxPrice - tick;
  Side effective_side = side;
  if (is_bid && bid_blocked && !ask_blocked) {
    effective_side = Side::kAsk;
  } else if (!is_bid && ask_blocked && !bid_blocked) {
    effective_side = Side::kBid;
  }
  const bool effective_is_bid = (effective_side == Side::kBid);

  const bool can_remove = (effective_side == Side::kBid && state->book.BidLevels() > 2) ||
                          (effective_side == Side::kAsk && state->book.AskLevels() > 2);
  const bool do_remove = can_remove && action_dist(state->rng) < 20;

  if (do_remove) {
    const int64_t price = effective_is_bid ? PickPriceFromMap(state->book.Bids(), &state->rng)
                                           : PickPriceFromMap(state->book.Asks(), &state->rng);
    return BookUpdate{effective_side, UpdateType::kRemove, price, 0};
  }

  std::uniform_int_distribution<uint32_t> level_dist(1, max_level);
  const uint32_t level = level_dist(state->rng);
  int64_t price = 0;
  if (effective_is_bid) {
    int64_t top_bid = state->mid_price > tick ? state->mid_price - tick : 0;
    if (!config_.allow_crossed_books && best_ask) {
      const int64_t cap = *best_ask > tick ? *best_ask - tick : 0;
      top_bid = std::min(top_bid, cap);
    }
    const int64_t offset = static_cast<int64_t>(level - 1) * tick;
    const int64_t raw = top_bid >= offset ? top_bid - offset : 0;
    if (!config_.allow_crossed_books && best_ask && *best_ask <= tick) {
      price = raw;
    } else {
      price = ClampPositive(raw, tick);
    }
  } else {
    int64_t top_ask =
        (state->mid_price <= kMaxPrice - tick) ? (state->mid_price + tick) : kMaxPrice;
    if (!config_.allow_crossed_books && best_bid) {
      const int64_t floor_ask = (*best_bid <= kMaxPrice - tick) ? (*best_bid + tick) : kMaxPrice;
      top_ask = std::max(top_ask, floor_ask);
    }
    const int64_t headroom = kMaxPrice - top_ask;
    const uint32_t max_offset_levels =
        static_cast<uint32_t>(std::min<int64_t>(max_level - 1, headroom / tick));
    std::uniform_int_distribution<uint32_t> ask_offset_dist(0, max_offset_levels);
    price = top_ask + static_cast<int64_t>(ask_offset_dist(state->rng)) * tick;
  }
  return BookUpdate{effective_side, UpdateType::kUpsert, price, size_dist(state->rng)};
}

mdd::Incremental Simulator::GenerateIncremental(const std::string& instrument_id,
                                                uint64_t due_steady_ns) {
  auto* state_ptr = FindState(instrument_id);
  if (state_ptr == nullptr) {
    throw std::runtime_error("unknown instrument: " + instrument_id);
  }

  InstrumentState& state = *state_ptr;
  std::lock_guard<std::mutex> lock(state.mu);
  BookUpdate update = GenerateBookUpdate(&state);

  std::string error;
  if (!state.book.Apply(update, &error)) {
    throw std::runtime_error("failed to apply simulated update: " + error);
  }

  const uint64_t prev_seq = state.seq;
  state.seq++;

  mdd::Incremental incremental;
  incremental.set_instrument_id(instrument_id);
  incremental.set_prev_seq(prev_seq);
  incremental.set_seq(state.seq);
  // Measure lateness entirely on the steady clock. Anchor each deadline
  // to its own generation timestamp so wall-clock slew cannot accumulate.
  const uint64_t late = common::ElapsedNs(due_steady_ns);
  incremental.set_server_timestamp_ns(common::NowNs());
  if (due_steady_ns && late < incremental.server_timestamp_ns())
    incremental.set_intended_timestamp_ns(incremental.server_timestamp_ns() - late);
  *incremental.add_updates() = ToProto(update);
  if (state.config.checksum_every_n && state.seq % state.config.checksum_every_n == 0) {
    incremental.set_checksum_depth(state.config.checksum_depth);
    incremental.set_book_crc32c(
        common::BookChecksum(state.book.Bids(), state.book.Asks(), state.config.checksum_depth));
  }
  return incremental;
}

mdd::Snapshot Simulator::BuildSnapshot(const std::string& instrument_id, uint32_t depth_override,
                                       bool is_reset, const std::string& reason) const {
  const auto* state_ptr = FindState(instrument_id);
  if (state_ptr == nullptr) {
    throw std::runtime_error("unknown instrument: " + instrument_id);
  }

  const InstrumentState& state = *state_ptr;
  std::lock_guard<std::mutex> lock(state.mu);

  mdd::Snapshot snapshot;
  snapshot.set_instrument_id(instrument_id);
  snapshot.set_snapshot_seq(state.seq);
  snapshot.set_is_reset(is_reset);
  snapshot.set_server_timestamp_ns(common::NowNs());
  snapshot.set_reason(reason);

  const size_t bid_depth = depth_override == 0 ? state.book.BidLevels() : depth_override;
  const size_t ask_depth = depth_override == 0 ? state.book.AskLevels() : depth_override;
  for (const auto& bid : state.book.TopBids(bid_depth)) {
    auto* level = snapshot.add_bids();
    level->set_price(bid.price);
    level->set_size(bid.size);
  }
  for (const auto& ask : state.book.TopAsks(ask_depth)) {
    auto* level = snapshot.add_asks();
    level->set_price(ask.price);
    level->set_size(ask.size);
  }

  if (state.config.checksum_depth) {
    const auto depth = depth_override ? std::min(depth_override, state.config.checksum_depth)
                                      : state.config.checksum_depth;
    snapshot.set_checksum_depth(depth);
    snapshot.set_book_crc32c(common::BookChecksum(state.book.Bids(), state.book.Asks(), depth));
  }
  return snapshot;
}

mdd::Watermark Simulator::BuildWatermark(const std::string& id) const {
  const auto* state = FindState(id);
  if (!state) throw std::invalid_argument("unknown instrument");
  std::lock_guard lock(state->mu);
  mdd::Watermark wm;
  wm.set_instrument_id(id);
  wm.set_seq(state->seq);
  if (state->config.checksum_depth) {
    wm.set_checksum_depth(state->config.checksum_depth);
    wm.set_book_crc32c(
        common::BookChecksum(state->book.Bids(), state->book.Asks(), wm.checksum_depth()));
  }
  return wm;
}

bool Simulator::ShouldEmitReset(const std::string& instrument_id) {
  auto* state_ptr = FindState(instrument_id);
  if (state_ptr == nullptr) {
    return false;
  }
  if (config_.reset_probability_ppm == 0) {
    return false;
  }

  std::lock_guard<std::mutex> lock(state_ptr->mu);
  std::uniform_int_distribution<uint32_t> dist(0, 999999);
  return dist(state_ptr->rng) < config_.reset_probability_ppm;
}

}  // namespace mdd::server
