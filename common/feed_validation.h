#pragma once

#include <cstdint>

#include "mdd.pb.h"

namespace mdd::common {

template <class Book, class Message>
bool MatchesCheckpoint(const Book& book, const Message& msg) {
  if (!msg.checksum_depth()) return !msg.has_book_crc32c();
  return msg.has_book_crc32c() && book.Checksum(msg.checksum_depth()) == msg.book_crc32c();
}

inline bool Follows(const mdd::Incremental& message, uint64_t last_seq,
                    bool allow_conflation = false) {
  return message.prev_seq() == last_seq && message.seq() > last_seq &&
         (message.conflated() ? allow_conflation && message.seq() - last_seq > 1
                              : message.seq() - last_seq == 1);
}

// Validate the entire message before mutating a book. A bad second delta must
// leave the first delta unapplied and the sequence unchanged.
inline bool ValidUpdates(const mdd::Incremental& message) {
  if (message.instrument_id().empty() || message.updates_size() == 0) return false;
  for (const auto& delta : message.updates()) {
    if (delta.side() != mdd::SIDE_BID && delta.side() != mdd::SIDE_ASK) return false;
    if (delta.price() < 0) return false;
    switch (delta.op()) {
      case mdd::DELTA_OP_UPSERT:
        if (delta.size() <= 0) return false;
        break;
      case mdd::DELTA_OP_REMOVE:
      case mdd::DELTA_OP_CLEAR:
        break;
      default:
        return false;
    }
  }
  return true;
}

inline bool ValidSnapshot(const mdd::Snapshot& snapshot) {
  auto ordered = [](const auto& levels, bool descending) {
    const mdd::PriceLevel* previous = nullptr;
    for (const auto& level : levels) {
      if (level.size() <= 0 || level.price() < 0) return false;
      if (previous != nullptr &&
          (descending ? previous->price() <= level.price() : previous->price() >= level.price())) {
        return false;
      }
      previous = &level;
    }
    return true;
  };
  return !snapshot.instrument_id().empty() && ordered(snapshot.bids(), true) &&
         ordered(snapshot.asks(), false);
}

}  // namespace mdd::common
