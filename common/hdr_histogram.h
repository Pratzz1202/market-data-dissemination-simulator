#pragma once
#include <algorithm>
#include <bit>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace mdd::common {

// HDR-style integer buckets. Exact for 0..2047, then 1024 equal-width
// buckets per power of two. No resizing or sorting on the recording path.
class Histogram {
 public:
  static constexpr uint64_t kLimit = 60'000'000'000ULL;
  Histogram() : counts_(Index(kLimit) + 1, 0) {}
  void Record(uint64_t value) {
    if (!samples_ || value < min_) min_ = value;
    max_ = std::max(max_, value);
    ++samples_;
    if (value > kLimit) ++overflow_;
    ++counts_[Index(std::min(value, kLimit))];
  }
  void Merge(const Histogram& other) {
    if (!other.samples_) return;
    if (!samples_ || other.min_ < min_) min_ = other.min_;
    max_ = std::max(max_, other.max_);
    samples_ += other.samples_;
    overflow_ += other.overflow_;
    for (size_t i = 0; i < counts_.size(); ++i) counts_[i] += other.counts_[i];
  }
  size_t StorageBytes() const { return counts_.capacity() * sizeof(uint64_t); }
  uint64_t Samples() const { return samples_; }
  uint64_t Max() const { return max_; }
  uint64_t Min() const { return min_; }
  uint64_t Overflow() const { return overflow_; }
  uint64_t Quantile(unsigned per_mille) const {
    if (!per_mille || per_mille > 1000) throw std::invalid_argument("percentile out of range");
    if (!samples_) return 0;
    uint64_t rank = (samples_ / 1000) * per_mille + (samples_ % 1000 * per_mille + 999) / 1000;
    for (size_t i = 0; i < counts_.size(); ++i) {
      if (rank <= counts_[i]) {
        if (i < 2048) return i;
        const auto shift = i / 1024 - 1;
        return (1024ULL + i % 1024) << shift;
      }
      rank -= counts_[i];
    }
    throw std::logic_error("invalid histogram count");
  }

 private:
  static size_t Index(uint64_t value) {
    if (value < 2048) return value;
    const auto shift = std::bit_width(value) - 11;
    return (value >> shift) + 1024 * shift;
  }
  std::vector<uint64_t> counts_;
  uint64_t samples_ = 0, overflow_ = 0, min_ = 0, max_ = 0;
};
}  // namespace mdd::common
