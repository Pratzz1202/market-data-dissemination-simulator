#include "client/order_book_view.h"

#include <algorithm>

#include "common/crc32c.h"
#include "common/feed_validation.h"

namespace mdd::client {

uint32_t OrderBookView::Checksum(uint32_t depth) const {
  return common::BookChecksum(bids_, asks_, depth);
}

void OrderBookView::Clear() {
  bids_.clear();
  asks_.clear();
}

void OrderBookView::ApplySnapshot(const mdd::Snapshot& snapshot) {
  bids_.clear();
  asks_.clear();

  for (const auto& level : snapshot.bids()) {
    if (level.size() > 0) {
      bids_[level.price()] = level.size();
    }
  }

  for (const auto& level : snapshot.asks()) {
    if (level.size() > 0) {
      asks_[level.price()] = level.size();
    }
  }
}

bool OrderBookView::ApplyIncremental(const mdd::Incremental& incremental, std::string* error) {
  if (!common::ValidUpdates(incremental)) {
    if (error != nullptr) *error = "invalid level delta";
    return false;
  }

  for (const auto& update : incremental.updates()) {
    auto apply = [&](auto& levels) {
      if (update.op() == mdd::DELTA_OP_UPSERT) {
        levels[update.price()] = update.size();
      } else if (update.op() == mdd::DELTA_OP_REMOVE) {
        levels.erase(update.price());
      } else {
        levels.clear();
      }
    };
    if (update.side() == mdd::SIDE_BID) {
      apply(bids_);
    } else {
      apply(asks_);
    }
  }
  return true;
}

std::vector<PriceSize> OrderBookView::TopBids(size_t depth) const {
  std::vector<PriceSize> out;
  if (depth == 0) return out;
  out.reserve(std::min(depth, bids_.size()));
  size_t count = 0;
  for (const auto& [price, size] : bids_) {
    out.push_back(PriceSize{price, size});
    if (++count >= depth) break;
  }
  return out;
}

std::vector<PriceSize> OrderBookView::TopAsks(size_t depth) const {
  std::vector<PriceSize> out;
  if (depth == 0) return out;
  out.reserve(std::min(depth, asks_.size()));
  size_t count = 0;
  for (const auto& [price, size] : asks_) {
    out.push_back(PriceSize{price, size});
    if (++count >= depth) break;
  }
  return out;
}

bool OrderBookView::IsCrossed() const {
  if (bids_.empty() || asks_.empty()) {
    return false;
  }
  return bids_.begin()->first >= asks_.begin()->first;
}

bool OrderBookView::Validate() const {
  for (const auto& [_, size] : bids_) {
    if (size <= 0) return false;
  }
  for (const auto& [_, size] : asks_) {
    if (size <= 0) return false;
  }
  return !IsCrossed();
}

}  // namespace mdd::client
