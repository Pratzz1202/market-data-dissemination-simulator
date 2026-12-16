#pragma once
#include <array>
#include <map>

#include "common/feed_validation.h"

namespace mdd::server {

// Fold absolute price mutations into an unsent tail. An invalid input or
// exceeded budget leaves the original queue untouched for snapshot fallback.
inline bool MergeTail(mdd::Incremental& tail, const mdd::Incremental& next, size_t limit,
                      const mdd::Watermark* end_state) {
  if (tail.instrument_id() != next.instrument_id() ||
      !common::Follows(tail, tail.prev_seq(), true) || !common::Follows(next, tail.seq()) ||
      !common::ValidUpdates(tail) || !common::ValidUpdates(next))
    return false;
  mdd::Incremental result = next;
  if (tail.has_book_crc32c() && !next.has_book_crc32c()) {
    if (!end_state || !end_state->has_book_crc32c() || end_state->seq() != next.seq() ||
        end_state->instrument_id() != next.instrument_id() ||
        end_state->checksum_depth() != tail.checksum_depth())
      return false;
    result.set_checksum_depth(end_state->checksum_depth());
    result.set_book_crc32c(end_state->book_crc32c());
  }
  struct SideChanges {
    const mdd::LevelDelta* clear = nullptr;
    std::map<int64_t, const mdd::LevelDelta*> by_price;
  };
  std::array<SideChanges, 2> sides;
  auto fold = [&](const mdd::Incremental& msg) {
    for (const auto& delta : msg.updates()) {
      auto& side = sides[delta.side() == mdd::SIDE_BID ? 0 : 1];
      if (delta.op() == mdd::DELTA_OP_CLEAR) {
        side.clear = &delta;
        side.by_price.clear();
      } else
        side.by_price[delta.price()] = &delta;
    }
  };
  fold(tail);
  fold(next);
  result.clear_updates();
  for (const auto& side : sides) {
    if (side.clear) *result.add_updates() = *side.clear;
    for (const auto& [price, delta] : side.by_price) *result.add_updates() = *delta;
  }
  if (static_cast<size_t>(result.updates_size()) > limit || !common::ValidUpdates(result))
    return false;
  result.set_prev_seq(tail.prev_seq());
  result.set_conflated(true);
  tail.Swap(&result);
  return true;
}
}  // namespace mdd::server
