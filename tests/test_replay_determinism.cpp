#include <cmath>
#include <filesystem>
#include <iterator>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/logging.h"
#include "common/recording.h"
#include "server/instrument_config.h"
#include "server/order_book.h"
#include "server/simulator.h"
#include "tests/test_util.h"

namespace {

// Removes the record file even when a CHECK fails mid-test.
struct ScopedTempFile {
  explicit ScopedTempFile(const std::string& name)
      : path((std::filesystem::temp_directory_path() / name).string()) {}
  ~ScopedTempFile() {
    std::error_code ec;
    std::filesystem::remove(path, ec);
  }
  std::string path;
};

mdd::server::RuntimeConfig BuildRuntimeConfig() {
  mdd::server::RuntimeConfig config;
  config.default_updates_per_sec = 1000;
  config.reset_probability_ppm = 0;
  config.allow_crossed_books = false;

  mdd::server::InstrumentRuntimeConfig btc;
  btc.instrument_id = "BTC-USD";
  btc.symbol = "BTCUSD";
  btc.publish_depth = 10;
  btc.tick_size = 1;
  btc.base_price = 5000000;
  btc.levels_per_side = 40;
  btc.updates_per_sec = 1000;
  btc.volatility = 0.08;
  config.instruments.push_back(btc);

  mdd::server::InstrumentRuntimeConfig eth;
  eth.instrument_id = "ETH-USD";
  eth.symbol = "ETHUSD";
  eth.publish_depth = 10;
  eth.tick_size = 1;
  eth.base_price = 300000;
  eth.levels_per_side = 40;
  eth.updates_per_sec = 1000;
  eth.volatility = 0.06;
  config.instruments.push_back(eth);

  return config;
}

bool SameDelta(const mdd::LevelDelta& a, const mdd::LevelDelta& b) {
  return a.side() == b.side() && a.op() == b.op() && a.price() == b.price() && a.size() == b.size();
}

bool SameIncrementalIgnoringTimestamp(const mdd::Incremental& a, const mdd::Incremental& b) {
  if (a.instrument_id() != b.instrument_id() || a.seq() != b.seq() ||
      a.prev_seq() != b.prev_seq() || a.updates_size() != b.updates_size()) {
    return false;
  }
  for (int i = 0; i < a.updates_size(); ++i) {
    if (!SameDelta(a.updates(i), b.updates(i))) {
      return false;
    }
  }
  return true;
}

bool SamePriceLevel(const mdd::PriceLevel& a, const mdd::PriceLevel& b) {
  return a.price() == b.price() && a.size() == b.size();
}

bool SameSnapshotBookIgnoringMeta(const mdd::Snapshot& a, const mdd::Snapshot& b) {
  if (a.instrument_id() != b.instrument_id() || a.snapshot_seq() != b.snapshot_seq() ||
      a.bids_size() != b.bids_size() || a.asks_size() != b.asks_size()) {
    return false;
  }
  for (int i = 0; i < a.bids_size(); ++i) {
    if (!SamePriceLevel(a.bids(i), b.bids(i))) {
      return false;
    }
  }
  for (int i = 0; i < a.asks_size(); ++i) {
    if (!SamePriceLevel(a.asks(i), b.asks(i))) {
      return false;
    }
  }
  return true;
}

int TestVolatilityAffectsPricesWithoutCrossing() {
  auto config = BuildRuntimeConfig();
  mdd::server::Simulator baseline(config, 42);
  config.instruments[0].volatility = 5000;
  mdd::server::Simulator volatile_feed(config, 42);
  bool different = false;
  for (int i = 0; i < 1000; ++i) {
    const auto a = baseline.GenerateIncremental("BTC-USD");
    const auto b = volatile_feed.GenerateIncremental("BTC-USD");
    if (a.updates(0).price() != b.updates(0).price()) different = true;
    const auto top = volatile_feed.BuildSnapshot("BTC-USD", 1);
    CHECK(top.bids_size() == 1 && top.asks_size() == 1);
    CHECK(top.bids(0).price() > 0 && top.bids(0).price() < top.asks(0).price());
  }
  CHECK(different);
  return 0;
}

int TestLowVolatilityAndDepthStability() {
  // 1. Explicit volatility == 0 must stay 0 (unset defaults to 0.05).
  mdd::InstrumentsConfig explicit_zero_proto;
  auto* inst_zero = explicit_zero_proto.add_instruments();
  inst_zero->set_instrument_id("ZERO");
  inst_zero->set_publish_depth(1);
  inst_zero->set_tick_size(1);
  inst_zero->set_base_price(10000);
  inst_zero->set_levels_per_side(10);
  inst_zero->set_volatility(0.0);

  mdd::InstrumentsConfig unset_proto;
  auto* inst_unset = unset_proto.add_instruments();
  inst_unset->set_instrument_id("UNSET");
  inst_unset->set_publish_depth(1);
  inst_unset->set_tick_size(1);
  inst_unset->set_base_price(10000);
  inst_unset->set_levels_per_side(10);

  const auto zero_runtime = mdd::server::BuildRuntimeConfig(explicit_zero_proto);
  const auto unset_runtime = mdd::server::BuildRuntimeConfig(unset_proto);
  CHECK(zero_runtime.instruments[0].volatility == 0.0);
  CHECK(unset_runtime.instruments[0].volatility == 0.05);

  // Zero volatility stays tightly anchored around base_price; nonzero excursions grow with vol.
  struct DispersionStats {
    double top_mid_excursion = 0.0;
    double outer_excursion = 0.0;
  };
  auto measure_dispersion = [](double vol) -> std::optional<DispersionStats> {
    DispersionStats stats;
    constexpr uint64_t kSeeds = 30;
    for (uint64_t seed = 1; seed <= kSeeds; ++seed) {
      auto cfg = BuildRuntimeConfig();
      cfg.instruments[0].volatility = vol;
      cfg.instruments[0].levels_per_side = 10;
      cfg.instruments[0].base_price = 100000;
      mdd::server::Simulator sim(cfg, seed);
      for (int i = 0; i < 2000; ++i) {
        (void)sim.GenerateIncremental("BTC-USD");
      }
      const auto snap = sim.BuildSnapshot("BTC-USD", 0);
      if (snap.bids_size() <= 0 || snap.asks_size() <= 0) {
        return std::nullopt;
      }
      const double top_mid = 0.5 * static_cast<double>(snap.bids(0).price() + snap.asks(0).price());
      const double min_bid = static_cast<double>(snap.bids(snap.bids_size() - 1).price());
      const double max_ask = static_cast<double>(snap.asks(snap.asks_size() - 1).price());
      stats.top_mid_excursion += std::abs(top_mid - 100000.0);
      stats.outer_excursion += std::max(std::abs(min_bid - 100000.0), std::abs(max_ask - 100000.0));
    }
    stats.top_mid_excursion /= static_cast<double>(kSeeds);
    stats.outer_excursion /= static_cast<double>(kSeeds);
    return stats;
  };
  const auto disp_zero = measure_dispersion(0.0);
  const auto disp_low = measure_dispersion(0.03);
  const auto disp_mid = measure_dispersion(0.08);
  const auto disp_high = measure_dispersion(0.50);
  CHECK(disp_zero.has_value() && disp_low.has_value() && disp_mid.has_value() &&
        disp_high.has_value());
  CHECK(disp_zero->top_mid_excursion < 5.0);
  CHECK(disp_zero->top_mid_excursion < disp_low->top_mid_excursion);
  CHECK(disp_low->top_mid_excursion < disp_mid->top_mid_excursion);
  CHECK(disp_zero->outer_excursion < disp_low->outer_excursion);
  CHECK(disp_low->outer_excursion < disp_mid->outer_excursion);
  CHECK(disp_mid->outer_excursion < disp_high->outer_excursion);

  // 2. Low-volatility trajectories differ (0.03 vs 0.08) and depth holds on every update.
  auto low_cfg = BuildRuntimeConfig();
  low_cfg.instruments[0].volatility = 0.03;
  low_cfg.instruments[0].levels_per_side = 30;
  low_cfg.instruments[0].base_price = 50000;

  auto high_cfg = low_cfg;
  high_cfg.instruments[0].volatility = 0.08;

  mdd::server::Simulator low_sim(low_cfg, 123);
  mdd::server::Simulator high_sim(high_cfg, 123);

  bool different = false;
  for (int i = 0; i < 4000; ++i) {
    const auto a = low_sim.GenerateIncremental("BTC-USD");
    const auto b = high_sim.GenerateIncremental("BTC-USD");
    if (a.updates(0).price() != b.updates(0).price()) different = true;
    const auto snap = high_sim.BuildSnapshot("BTC-USD", 0);
    CHECK(snap.bids_size() >= 10 && snap.asks_size() >= 10);
    CHECK(snap.bids(0).price() < snap.asks(0).price());
  }
  CHECK(different);

  // 3. Extreme INT64_MAX boundary configs must not overflow signed 64-bit arithmetic.
  mdd::InstrumentsConfig extreme_proto;
  auto* ext = extreme_proto.add_instruments();
  ext->set_instrument_id("EXTREME");
  ext->set_publish_depth(1);
  ext->set_levels_per_side(4);
  ext->set_base_price(1);
  ext->set_tick_size(2305843009213693951LL);
  ext->set_volatility(0.01);
  const auto extreme_runtime = mdd::server::BuildRuntimeConfig(extreme_proto);
  mdd::server::Simulator extreme_sim(extreme_runtime, 1);
  for (int i = 0; i < 2000; ++i) {
    (void)extreme_sim.GenerateIncremental("EXTREME");
    const auto top = extreme_sim.BuildSnapshot("EXTREME", 1);
    CHECK(top.bids_size() == 1 && top.asks_size() == 1);
    CHECK(top.bids(0).price() >= 0 && top.bids(0).price() < top.asks(0).price());
  }

  auto moving_extreme_cfg = BuildRuntimeConfig();
  const int64_t big_tick = (std::numeric_limits<int64_t>::max() - 1) / 8;
  moving_extreme_cfg.instruments[0].tick_size = big_tick;
  moving_extreme_cfg.instruments[0].base_price = 2 * big_tick + 1;
  moving_extreme_cfg.instruments[0].levels_per_side = 4;
  moving_extreme_cfg.instruments[0].volatility = 0.25;
  mdd::server::Simulator moving_extreme_sim(moving_extreme_cfg, 9);
  for (int i = 0; i < 2000; ++i) {
    (void)moving_extreme_sim.GenerateIncremental("BTC-USD");
    const auto top = moving_extreme_sim.BuildSnapshot("BTC-USD", 1);
    CHECK(top.bids_size() == 1 && top.asks_size() == 1);
    CHECK(top.bids(0).price() >= 0 && top.bids(0).price() < top.asks(0).price());
  }

  bool rejected_overflow_cfg = false;
  auto bad_extreme_cfg = BuildRuntimeConfig();
  bad_extreme_cfg.instruments[0].base_price = 1;
  bad_extreme_cfg.instruments[0].tick_size = std::numeric_limits<int64_t>::max();
  bad_extreme_cfg.instruments[0].levels_per_side = 4;
  try {
    mdd::server::Simulator bad_sim(bad_extreme_cfg, 1);
    (void)bad_sim;
  } catch (const std::invalid_argument&) {
    rejected_overflow_cfg = true;
  }
  CHECK(rejected_overflow_cfg);

  // 4. Minimum base_price and tick_size must remain valid and uncrossed.
  auto edge_cfg = BuildRuntimeConfig();
  edge_cfg.instruments[0].base_price = 1;
  edge_cfg.instruments[0].tick_size = 1;
  edge_cfg.instruments[0].levels_per_side = 4;
  mdd::server::Simulator edge_sim(edge_cfg, 7);
  for (int i = 0; i < 1000; ++i) {
    (void)edge_sim.GenerateIncremental("BTC-USD");
    const auto top = edge_sim.BuildSnapshot("BTC-USD", 1);
    CHECK(top.bids_size() == 1 && top.asks_size() == 1);
    CHECK(top.bids(0).price() >= 0 && top.bids(0).price() < top.asks(0).price());
  }
  return 0;
}

int TestDeterministicSequenceWithSeed() {
  const auto config = BuildRuntimeConfig();
  mdd::server::Simulator sim_a(config, 777);
  mdd::server::Simulator sim_b(config, 777);

  const std::vector<std::string> instruments = {"BTC-USD", "ETH-USD"};
  for (int i = 0; i < 300; ++i) {
    for (const auto& instrument : instruments) {
      const auto inc_a = sim_a.GenerateIncremental(instrument);
      const auto inc_b = sim_b.GenerateIncremental(instrument);
      CHECK(SameIncrementalIgnoringTimestamp(inc_a, inc_b));
    }
  }

  for (const auto& instrument : instruments) {
    const auto snap_a = sim_a.BuildSnapshot(instrument, 0, false, "CHECK");
    const auto snap_b = sim_b.BuildSnapshot(instrument, 0, false, "CHECK");
    CHECK(SameSnapshotBookIgnoringMeta(snap_a, snap_b));
  }

  return 0;
}

int TestRecordReplayFinalStateConsistency() {
  const auto config = BuildRuntimeConfig();
  mdd::server::Simulator simulator(config, 2024);

  const ScopedTempFile record_file("mdd_replay_determinism_" +
                                   mdd::common::ToString(mdd::common::NowNs()) + ".record");
  mdd::common::Recorder recorder;
  std::string open_error;
  CHECK(recorder.Open(record_file.path, &open_error));

  // Baseline snapshot first, mirroring what the service records at startup.
  CHECK(recorder.RecordSnapshot(simulator.BuildSnapshot("BTC-USD", 0, false, "BASELINE")));

  for (int i = 0; i < 400; ++i) {
    auto inc = simulator.GenerateIncremental("BTC-USD");
    CHECK(recorder.RecordIncremental(inc));
  }

  const auto expected_snapshot = simulator.BuildSnapshot("BTC-USD", 0, false, "EXPECTED_FINAL");
  recorder.Close();

  mdd::common::RecordReader reader;
  CHECK(reader.Open(record_file.path, &open_error));

  mdd::server::OrderBook replay_book;
  bool has_seq = false;
  uint64_t last_seq = 0;

  while (true) {
    const auto maybe_event = reader.Next();
    if (!maybe_event.has_value()) {
      break;
    }

    const auto& event = maybe_event.value();
    if (event.has_incremental()) {
      const auto& incremental = event.incremental();
      CHECK(has_seq);
      CHECK(incremental.prev_seq() == last_seq);

      std::vector<mdd::server::BookUpdate> updates;
      updates.reserve(incremental.updates_size());
      for (const auto& delta : incremental.updates()) {
        updates.push_back(mdd::server::FromProto(delta));
      }

      std::string apply_error;
      CHECK(replay_book.ApplyBatch(updates, &apply_error));

      last_seq = incremental.seq();
    } else if (event.has_snapshot()) {
      const auto& snapshot = event.snapshot();
      std::vector<mdd::server::Level> bids;
      bids.reserve(snapshot.bids_size());
      for (const auto& level : snapshot.bids()) {
        bids.push_back(mdd::server::Level{level.price(), level.size()});
      }
      std::vector<mdd::server::Level> asks;
      asks.reserve(snapshot.asks_size());
      for (const auto& level : snapshot.asks()) {
        asks.push_back(mdd::server::Level{level.price(), level.size()});
      }
      replay_book.Replace(bids, asks);
      has_seq = true;
      last_seq = snapshot.snapshot_seq();
    }
  }

  CHECK(!reader.Failed());
  CHECK(reader.Verified());
  CHECK(has_seq);
  CHECK(last_seq == expected_snapshot.snapshot_seq());

  // Full-book comparison against the live simulator state.
  const auto replay_bids = replay_book.TopBids(replay_book.BidLevels());
  const auto replay_asks = replay_book.TopAsks(replay_book.AskLevels());
  CHECK(static_cast<int>(replay_bids.size()) == expected_snapshot.bids_size());
  CHECK(static_cast<int>(replay_asks.size()) == expected_snapshot.asks_size());
  for (int i = 0; i < expected_snapshot.bids_size(); ++i) {
    CHECK(replay_bids[static_cast<size_t>(i)].price == expected_snapshot.bids(i).price());
    CHECK(replay_bids[static_cast<size_t>(i)].size == expected_snapshot.bids(i).size());
  }
  for (int i = 0; i < expected_snapshot.asks_size(); ++i) {
    CHECK(replay_asks[static_cast<size_t>(i)].price == expected_snapshot.asks(i).price());
    CHECK(replay_asks[static_cast<size_t>(i)].size == expected_snapshot.asks(i).size());
  }

  return 0;
}

int TestRecordingBoundaries() {
  const ScopedTempFile file("mdd_boundary_" + mdd::common::ToString(mdd::common::NowNs()));
  mdd::common::Recorder recorder;
  CHECK(recorder.Open(file.path, nullptr));
  mdd::Snapshot snapshot;
  snapshot.set_instrument_id("BOOK");
  CHECK(recorder.RecordSnapshot(snapshot));
  CHECK(recorder.RecordSnapshot(snapshot));
  CHECK(recorder.Close());
  std::ifstream in(file.path, std::ios::binary);
  const std::string data((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
  CHECK(data.substr(0, 4) == "MDD2");
  in.close();
  // Includes exact frame boundaries, missing footer and partial footer.
  for (size_t n = 4; n < data.size(); ++n) {
    std::ofstream(file.path, std::ios::binary) << data.substr(0, n);
    mdd::common::RecordReader reader;
    CHECK(reader.Open(file.path, nullptr));
    while (reader.Next()) {
    }
    CHECK(reader.Failed() && !reader.Verified());
  }
  // This edit still parses as a valid protobuf.
  auto changed = data;
  changed.at(changed.find("BOOK")) = 'L';
  std::ofstream(file.path, std::ios::binary) << changed;
  mdd::common::RecordReader reader;
  CHECK(reader.Open(file.path, nullptr));
  CHECK(reader.Next()->snapshot().instrument_id() == "LOOK");
  CHECK(reader.Next().has_value());
  CHECK(!reader.Next() && reader.Failed());
  std::ofstream(file.path, std::ios::binary) << data.substr(4, data.size() - 20);
  CHECK(reader.Open(file.path, nullptr));
  CHECK(reader.Next() && reader.Next() && !reader.Next());
  CHECK(!reader.Failed() && !reader.Verified());
  return 0;
}

int TestCorruptRecords() {
  const ScopedTempFile file("mdd_corrupt_" + mdd::common::ToString(mdd::common::NowNs()));
  const std::vector<std::string> cases = {
      std::string("\x01\x00", 2),              // partial header
      std::string("\x04\x00\x00\x00\x01", 5),  // partial payload
      std::string("\x01\x00\x00\x00\xff", 5),  // invalid protobuf
      std::string("\xff\xff\xff\xff", 4),      // oversized length
      std::string(4, '\0'),                    // missing event
  };
  for (const auto& bytes : cases) {
    mdd::common::Recorder recorder;
    CHECK(recorder.Open(file.path, nullptr));
    mdd::Snapshot snapshot;
    snapshot.set_instrument_id("X");
    CHECK(recorder.RecordSnapshot(snapshot));
    recorder.Close();
    std::ofstream(file.path, std::ios::app | std::ios::binary) << bytes;
    mdd::common::RecordReader reader;
    CHECK(reader.Open(file.path, nullptr));
    CHECK(reader.Next().has_value());
    CHECK(!reader.Next().has_value());
    CHECK(reader.Failed());
  }
  return 0;
}

}  // namespace

int main() {
  if (TestVolatilityAffectsPricesWithoutCrossing() != 0) return 1;
  if (TestLowVolatilityAndDepthStability() != 0) return 1;
  if (TestRecordingBoundaries() != 0) return 1;
  if (TestCorruptRecords() != 0) return 1;
  if (TestDeterministicSequenceWithSeed() != 0) return 1;
  if (TestRecordReplayFinalStateConsistency() != 0) return 1;

  std::cout << "test_replay_determinism passed\n";
  return 0;
}
