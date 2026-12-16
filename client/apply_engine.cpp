#include "client/apply_engine.h"

#include "common/feed_validation.h"

namespace mdd::client {
namespace {
template <class Msg>
bool Verified(const OrderBookView& book, const Msg& msg) {
  if (!msg.checksum_depth()) return !msg.has_book_crc32c();
  return msg.has_book_crc32c() && book.Checksum(msg.checksum_depth()) == msg.book_crc32c();
}
ApplyResult Mismatch(InstrumentState& state) {
  state.book.Clear();
  state.has_seq = false;
  return {ApplyDecision::kNeedResync, "CHECKSUM_MISMATCH", state.last_seq, 0, 0};
}
}  // namespace

void ApplyEngine::SetSubscribed(const std::string& instrument_id, uint32_t depth) {
  std::lock_guard<std::mutex> lock(mu_);
  auto& state = states_[instrument_id];
  state.subscribed = true;
  state.depth = depth;
}

void ApplyEngine::OnUnsubscribed(const std::string& instrument_id) {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = states_.find(instrument_id);
  if (it == states_.end()) {
    return;
  }
  it->second.subscribed = false;
  it->second.has_seq = false;
  it->second.resync_inflight = false;
  it->second.last_seq = 0;
  it->second.book.Clear();
}

bool ApplyEngine::OnSnapshot(const mdd::Snapshot& snapshot, bool* mismatch) {
  if (mismatch) *mismatch = false;
  std::lock_guard<std::mutex> lock(mu_);
  auto it = states_.find(snapshot.instrument_id());
  if (it == states_.end() || !it->second.subscribed || !common::ValidSnapshot(snapshot))
    return false;
  auto& state = it->second;
  if (snapshot.snapshot_seq() < state.last_seq) return false;
  OrderBookView next;
  next.ApplySnapshot(snapshot);
  if (!Verified(next, snapshot)) {
    if (mismatch) *mismatch = true;
    return false;
  }
  state.has_seq = true;
  state.resync_inflight = false;
  state.last_seq = snapshot.snapshot_seq();
  if (state.depth == 0) {
    state.depth = static_cast<uint32_t>(std::max(snapshot.bids_size(), snapshot.asks_size()));
  }
  state.book = std::move(next);
  return true;
}

std::optional<uint64_t> ApplyEngine::LastSeq(const std::string& instrument_id) const {
  std::lock_guard<std::mutex> lock(mu_);
  const auto it = states_.find(instrument_id);
  if (it == states_.end() || !it->second.subscribed || !it->second.has_seq) {
    return std::nullopt;
  }
  return it->second.last_seq;
}

ApplyResult ApplyEngine::OnIncremental(const mdd::Incremental& incremental, bool allow_conflation) {
  std::lock_guard<std::mutex> lock(mu_);
  ApplyResult result;

  auto it = states_.find(incremental.instrument_id());
  if (it == states_.end() || !it->second.subscribed) {
    result.decision = ApplyDecision::kIgnored;
    result.reason = "NOT_SUBSCRIBED";
    return result;
  }

  auto& state = it->second;

  if (state.resync_inflight) {
    result.reason = "RESYNC_PENDING";
    return result;
  }

  if (!state.has_seq) {
    result.decision = ApplyDecision::kNeedResync;
    result.reason = "MISSING_SNAPSHOT";
    return result;
  }

  if (incremental.seq() <= state.last_seq) {
    result.decision = ApplyDecision::kNeedResync;
    result.reason = "OUT_OF_ORDER_OR_DUPLICATE";
    result.expected_prev = state.last_seq;
    result.got_prev = incremental.prev_seq();
    return result;
  }

  if (!common::Follows(incremental, state.last_seq, allow_conflation)) {
    result.decision = ApplyDecision::kNeedResync;
    result.reason = "GAP";
    result.expected_prev = state.last_seq;
    result.got_prev = incremental.prev_seq();
    return result;
  }

  std::string apply_error;
  if (!state.book.ApplyIncremental(incremental, &apply_error)) {
    result.decision = ApplyDecision::kNeedResync;
    result.reason = "APPLY_FAILED:" + apply_error;
    result.expected_prev = state.last_seq;
    result.got_prev = incremental.prev_seq();
    return result;
  }

  if (!Verified(state.book, incremental)) return Mismatch(state);
  state.last_seq = incremental.seq();
  result.decision = ApplyDecision::kApplied;
  result.reason = "APPLIED";
  result.seq = incremental.seq();
  return result;
}

ApplyResult ApplyEngine::OnWatermark(const mdd::Watermark& watermark) {
  std::lock_guard<std::mutex> lock(mu_);
  const auto it = states_.find(watermark.instrument_id());
  if (it == states_.end() || !it->second.subscribed || it->second.resync_inflight) return {};
  auto& state = it->second;
  if (state.has_seq && watermark.seq() == state.last_seq) {
    if (!Verified(state.book, watermark)) return Mismatch(state);
    if (watermark.has_book_crc32c())
      return {ApplyDecision::kApplied, "VERIFIED", state.last_seq, 0, state.last_seq};
  }
  if (state.has_seq && watermark.seq() <= state.last_seq) return {};
  return {ApplyDecision::kNeedResync, "WATERMARK_GAP", state.last_seq, watermark.seq(), 0};
}

void ApplyEngine::OnDisconnect() {
  std::lock_guard<std::mutex> lock(mu_);
  for (auto& [_, state] : states_) {
    state.book.Clear();
    state.has_seq = false;
    state.last_seq = 0;
    state.resync_inflight = false;
  }
}

bool ApplyEngine::BeginResync(const std::string& instrument_id) {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = states_.find(instrument_id);
  if (it == states_.end()) {
    return false;
  }
  if (!it->second.subscribed || it->second.resync_inflight) {
    return false;
  }
  it->second.resync_inflight = true;
  return true;
}

void ApplyEngine::EndResync(const std::string& instrument_id) {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = states_.find(instrument_id);
  if (it == states_.end()) {
    return;
  }
  it->second.resync_inflight = false;
}

std::optional<InstrumentState> ApplyEngine::GetState(const std::string& instrument_id) const {
  std::lock_guard<std::mutex> lock(mu_);
  const auto it = states_.find(instrument_id);
  if (it == states_.end()) {
    return std::nullopt;
  }
  return it->second;
}

}  // namespace mdd::client
