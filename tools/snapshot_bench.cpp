#include <cstdint>
#include <iostream>

#include "client/order_book_view.h"
#include "common/hdr_histogram.h"
#include "common/progress.h"
#include "server/simulator.h"

// Isolate reconstruction of a decoded message. Real stream timings include
// validation, locks and checksums as well as rebuilding both sides.
int main() {
  std::cout << "levels_per_side,iterations,p50_ns,p99_ns,max_ns\n";
  for (const uint32_t depth : {40, 250, 1000}) {
    mdd::server::RuntimeConfig cfg;
    auto& x = cfg.instruments.emplace_back();
    x.instrument_id = "BOOK";
    x.base_price = 5'000'000;
    x.tick_size = 1;
    x.levels_per_side = depth;
    x.checksum_depth = UINT32_MAX;
    x.checksum_every_n = 1;
    mdd::server::Simulator source(cfg, 123);
    auto snapshot = source.BuildSnapshot("BOOK");
    mdd::client::OrderBookView book;
    mdd::common::Histogram costs;
    for (int i = 0; i < 2100; ++i) {
      const auto start = mdd::common::MonotonicNs();
      book.ApplySnapshot(snapshot);
      const auto elapsed = mdd::common::MonotonicNs() - start;
      if (i >= 100) costs.Record(elapsed);
    }
    if (book.Checksum(UINT32_MAX) != snapshot.book_crc32c()) return 1;
    std::cout << depth << ',' << costs.Samples() << ',' << costs.Quantile(500) << ','
              << costs.Quantile(990) << ',' << costs.Max() << '\n';
  }
}
