#include <algorithm>
#include <chrono>
#include <cstdint>
#include <random>
#include <vector>

#include "common/hdr_histogram.h"
#include "common/schedule.h"
#include "server/simulator.h"
#include "tests/test_util.h"
#include "tools/metrics_client.h"

namespace {
using namespace std::chrono_literals;
using mdd::common::Histogram;
using mdd::common::Schedule;

int RemoteCounters() {
  mdd::common::MetricsRegistry registry;
  registry.IncrementIncrementals(7);
  registry.IncrementSuperseded(3);
  const auto body = registry.ToPrometheusText();
  auto parsed = mdd::bench::ParseServerMetrics(body);
  CHECK(parsed && parsed->total_incrementals == 7 && parsed->total_superseded == 3);
  const auto baseline = parsed.value();
  auto current = baseline;
  current.total_incrementals++;
  current.incremental_rate_per_sec = 0;
  CHECK(!mdd::bench::CountersDecreased(current, baseline));
  current.total_superseded = 0;
  CHECK(mdd::bench::CountersDecreased(current, baseline));
  CHECK(!mdd::bench::ParseServerMetrics("mdd_incrementals_total 7\n"));
  const std::string field = "mdd_incrementals_total 7";
  for (const auto* value : {"-1", "7foo", "18446744073709551616"}) {
    auto malformed = body;
    malformed.replace(body.find(field) + field.size() - 1, 1, value);
    CHECK(!mdd::bench::ParseServerMetrics(malformed));
  }
  return 0;
}

int ScheduleTests() {
  CHECK(!Schedule::Valid(1000, 11, 200, 100000));
  CHECK(!Schedule::Valid(1000, 2, 0, 100000));
  CHECK(!Schedule::Valid(1000, 2, 200, 0));
  CHECK(!Schedule::Valid(1'000'000'000, 2, 1, 100000));
  CHECK(Schedule(0).Offset(1) == std::chrono::nanoseconds::max());
  CHECK(Schedule(3).Offset(3) == 1s);
  CHECK(Schedule(777).Offset(777ULL * 3600) == 3600s);
  for (uint32_t m : {1, 3, 5, 8, 10}) {
    Schedule paced(1000, m, 200, 100000);
    CHECK(paced.Offset(0) == 0ns);
    for (uint64_t i = 1; i <= 30000; ++i) CHECK(paced.Offset(i) > paced.Offset(i - 1));
    CHECK(paced.Offset(29999) < 30s && paced.Offset(30000) == 30s);
    CHECK(paced.Offset(uint64_t{20} * m - 1) < 20ms);
    CHECK(paced.Offset(uint64_t{20} * m) == (m == 10 ? 200ms : 20ms));
  }
  CHECK(Schedule(1000, 5, 200, 100000).Offset(101) == 21800us);
  // Nonintegral events per period. Discarding each cycle's remainder loses 6 events/s.
  CHECK(Schedule(13, 4, 100, 100000).Offset(390) == 30s);
  return 0;
}

int Histograms() {
  Histogram empty;
  CHECK(empty.Samples() == 0 && empty.Quantile(500) == 0);
  empty.Record(0);
  CHECK(empty.Quantile(999) == 0);
  Histogram a, b;
  const auto bytes = a.StorageBytes();
  std::vector<uint64_t> values;
  std::mt19937_64 rng(91);
  for (uint64_t i = 0; i < 100000; ++i) {
    auto value = rng() % (Histogram::kLimit + 1);
    values.push_back(value);
    (i % 2 ? a : b).Record(value);
  }
  a.Merge(b);
  std::sort(values.begin(), values.end());
  CHECK(a.Samples() == values.size() && a.Min() == values.front() && a.Max() == values.back());
  for (unsigned p = 1; p <= 1000; ++p) {
    auto expected = values[p * 100 - 1];
    CHECK(expected >= a.Quantile(p));
    CHECK((expected - a.Quantile(p)) * 500 <= expected);
  }
  for (uint64_t v : std::vector<uint64_t>{1, 2, 2047, 2048, 2049, 4095, 4096, Histogram::kLimit}) {
    Histogram h;
    h.Record(v);
    CHECK(h.Max() == v && !h.Overflow());
    CHECK(h.Quantile(500) <= v && (v - h.Quantile(500)) * 500 <= v);
  }
  Histogram overflow;
  overflow.Record(61'000'000'000ULL);
  overflow.Record(UINT64_MAX);
  a.Merge(overflow);
  CHECK(a.StorageBytes() == bytes);
  CHECK(a.Overflow() == 2 && a.Max() == UINT64_MAX && a.Quantile(1000) <= Histogram::kLimit);
  return 0;
}

int IdenticalBookPaths() {
  mdd::server::RuntimeConfig config;
  auto& x = config.instruments.emplace_back();
  x.instrument_id = "X";
  x.base_price = 10000;
  x.tick_size = 1;
  x.updates_per_sec = 1000;
  x.levels_per_side = 40;
  x.volatility = .08;
  mdd::server::Simulator periodic(config, 123);
  x.burst_period_ms = 200;
  x.burst_duty_ppm = 100000;
  x.burst_multiplier = 5;
  x.checksum_every_n = 100;
  x.checksum_depth = 10;
  mdd::server::Simulator burst(config, 123);
  for (int i = 0; i < 30000; ++i) {
    auto one = periodic.GenerateIncremental("X");
    auto two = burst.GenerateIncremental("X");
    CHECK(one.seq() == two.seq());
    CHECK(one.updates(0).SerializeAsString() == two.updates(0).SerializeAsString());
    CHECK(two.has_book_crc32c() == (two.seq() % 100 == 0));
  }
  return 0;
}
}  // namespace
int main() { return RemoteCounters() || ScheduleTests() || Histograms() || IdenticalBookPaths(); }
