#include "server/order_book.h"

#include <algorithm>

#include "common/crc32c.h"

namespace mdd::server {

namespace {
bool Valid(const BookUpdate& update, std::string* error) {
  const char* problem = nullptr;
  if (update.side != Side::kBid && update.side != Side::kAsk) {
    problem = "unknown side";
  } else if (update.price < 0) {
    problem = "price must be >= 0";
  } else if (update.type == UpdateType::kUpsert) {
    if (update.size <= 0) problem = "upsert size must be > 0";
  } else if (update.type != UpdateType::kRemove && update.type != UpdateType::kClear) {
    problem = "unknown update type";
  }
  if (problem && error) *error = problem;
  return !problem;
}
}  // namespace

void OrderBook::ApplyValidated(const BookUpdate& update) {
  auto apply = [&](auto& levels) {
    switch (update.type) {
      case UpdateType::kUpsert:
        levels[update.price] = update.size;
        break;
      case UpdateType::kRemove:
        levels.erase(update.price);
        break;
      case UpdateType::kClear:
        levels.clear();
        break;
    }
  };
  if (update.side == Side::kBid)
    apply(bids_);
  else
    apply(asks_);
}

bool OrderBook::Apply(const BookUpdate& update, std::string* error) {
  if (!Valid(update, error)) return false;
  ApplyValidated(update);
  return true;
}

bool OrderBook::ApplyBatch(const std::vector<BookUpdate>& updates, std::string* error) {
  for (const auto& update : updates) {
    if (!Valid(update, error)) return false;
  }
  for (const auto& update : updates) ApplyValidated(update);
  return true;
}

void OrderBook::Clear() {
  bids_.clear();
  asks_.clear();
}

void OrderBook::Replace(const std::vector<Level>& bids, const std::vector<Level>& asks) {
  bids_.clear();
  asks_.clear();
  for (const auto& level : bids) {
    if (level.size > 0) {
      bids_[level.price] = level.size;
    }
  }
  for (const auto& level : asks) {
    if (level.size > 0) {
      asks_[level.price] = level.size;
    }
  }
}

std::vector<Level> OrderBook::TopBids(size_t depth) const {
  std::vector<Level> levels;
  if (depth == 0) return levels;
  levels.reserve(std::min(depth, bids_.size()));
  size_t count = 0;
  for (const auto& [price, size] : bids_) {
    levels.push_back(Level{price, size});
    if (++count >= depth) {
      break;
    }
  }
  return levels;
}

std::vector<Level> OrderBook::TopAsks(size_t depth) const {
  std::vector<Level> levels;
  if (depth == 0) return levels;
  levels.reserve(std::min(depth, asks_.size()));
  size_t count = 0;
  for (const auto& [price, size] : asks_) {
    levels.push_back(Level{price, size});
    if (++count >= depth) {
      break;
    }
  }
  return levels;
}

std::optional<int64_t> OrderBook::BestBid() const {
  if (bids_.empty()) {
    return std::nullopt;
  }
  return bids_.begin()->first;
}

std::optional<int64_t> OrderBook::BestAsk() const {
  if (asks_.empty()) {
    return std::nullopt;
  }
  return asks_.begin()->first;
}

uint32_t OrderBook::Checksum(uint32_t depth) const {
  return common::BookChecksum(bids_, asks_, depth);
}

bool OrderBook::IsCrossed() const {
  if (bids_.empty() || asks_.empty()) {
    return false;
  }
  return bids_.begin()->first >= asks_.begin()->first;
}

bool OrderBook::Validate(bool allow_crossed_books) const {
  for (const auto& [_, size] : bids_) {
    if (size <= 0) {
      return false;
    }
  }
  for (const auto& [_, size] : asks_) {
    if (size <= 0) {
      return false;
    }
  }
  if (!allow_crossed_books && IsCrossed()) {
    return false;
  }
  return true;
}

size_t OrderBook::BidLevels() const { return bids_.size(); }
size_t OrderBook::AskLevels() const { return asks_.size(); }

const std::map<int64_t, int64_t, std::greater<int64_t>>& OrderBook::Bids() const { return bids_; }

const std::map<int64_t, int64_t, std::less<int64_t>>& OrderBook::Asks() const { return asks_; }

BookUpdate FromProto(const mdd::LevelDelta& delta) {
  BookUpdate update;
  update.side = FromProtoSide(delta.side());
  switch (delta.op()) {
    case mdd::DELTA_OP_UPSERT:
      update.type = UpdateType::kUpsert;
      break;
    case mdd::DELTA_OP_REMOVE:
      update.type = UpdateType::kRemove;
      break;
    case mdd::DELTA_OP_CLEAR:
      update.type = UpdateType::kClear;
      break;
    default:
      update.type = UpdateType::kUpsert;
      break;
  }
  update.price = delta.price();
  update.size = delta.size();
  return update;
}

mdd::LevelDelta ToProto(const BookUpdate& update) {
  mdd::LevelDelta delta;
  delta.set_side(ToProtoSide(update.side));
  switch (update.type) {
    case UpdateType::kUpsert:
      delta.set_op(mdd::DELTA_OP_UPSERT);
      break;
    case UpdateType::kRemove:
      delta.set_op(mdd::DELTA_OP_REMOVE);
      break;
    case UpdateType::kClear:
      delta.set_op(mdd::DELTA_OP_CLEAR);
      break;
  }
  delta.set_price(update.price);
  delta.set_size(update.size);
  return delta;
}

mdd::Side ToProtoSide(Side side) { return side == Side::kBid ? mdd::SIDE_BID : mdd::SIDE_ASK; }

Side FromProtoSide(mdd::Side side) { return side == mdd::SIDE_ASK ? Side::kAsk : Side::kBid; }

}  // namespace mdd::server
