#include "tests/test_util.h"
#include "tools/fanout.h"

int main() {
  mdd::bench::Fanout sample(100, 200, 10, 14);
  const auto one = sample.AddClient({{95, 90, 10}, {110, 105, 11}, {140, 130, 12}, {170, 165, 0}});
  // Age spans 10..20, 5..35, 10..40 and 5..35. Include the silent tail.
  CHECK(one.area == 2100);
  CHECK(one.covered_ns == 100 && one.peak_ns == 40);
  const auto two = sample.AddClient({{120, 105, 11}, {160, 0, 0}, {190, 185, 14}, {200, 195, 15}});
  CHECK(two.covered_ns == 50 && two.peak_ns == 55);
  CHECK(sample.Generated() == 4);
  CHECK(sample.Seen() == 3);
  const auto widths = sample.CompleteWindows();
  CHECK(widths.size() == 1 && widths[0] == 10);

  mdd::bench::Fanout outage(100, 200, 10, 100);
  const auto silent = outage.AddClient({{99, 95, 0}});
  CHECK(silent.covered_ns == 100 && silent.area == 5500 && silent.peak_ns == 105);
  CHECK(outage.Seen() == 0 && outage.Generated() == 90);
  const auto empty = outage.AddClient({});
  CHECK(empty.covered_ns == 0);
  return 0;
}
