#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <unordered_map>
#include <vector>

namespace mdd::bench {

// One ordered trace per client. A snapshot refreshes the view without
// delivering the missing incrementals. A disconnect invalidates the view.
struct Observation {
  uint64_t applied_ns;
  uint64_t generated_ns;  // zero on disconnect
  uint64_t seq;           // zero for snapshots and disconnects
};

struct Age {
  long double area = 0;
  uint64_t covered_ns = 0;
  uint64_t peak_ns = 0;

  void Add(uint64_t begin, uint64_t end, uint64_t generated) {
    if (generated == 0 || end <= begin) return;
    const uint64_t width = end - begin;
    covered_ns += width;
    area += static_cast<long double>(width) *
            (static_cast<long double>(begin - generated) + static_cast<long double>(width) / 2.0L);
    peak_ns = std::max(peak_ns, end - generated);
  }
};

class Fanout {
 public:
  Fanout(uint64_t begin, uint64_t end, uint64_t initial_seq, uint64_t final_seq)
      : begin_(begin), end_(end), initial_(initial_seq), final_(final_seq) {
    if (begin >= end || initial_seq > final_seq)
      throw std::invalid_argument("invalid observation window");
  }

  Age AddClient(const std::vector<Observation>& trace) {
    Age age;
    uint64_t last = 0;
    uint64_t source = 0;
    uint64_t previous_seq = 0;
    for (const auto& event : trace) {
      if (event.applied_ns >= end_) break;
      if (event.applied_ns < last || event.generated_ns > event.applied_ns)
        throw std::invalid_argument("clock moved backwards");
      age.Add(std::max(begin_, last), event.applied_ns, source);
      last = event.applied_ns;
      source = event.generated_ns;
      if (last < begin_ || event.seq <= initial_ || event.seq > final_) continue;
      if (event.seq <= previous_seq) throw std::invalid_argument("non-increasing applied sequence");
      previous_seq = event.seq;
      auto& span = spans_[event.seq];
      if (span.count++ == 0) span.first = last;
      span.first = std::min(span.first, last);
      span.last = std::max(span.last, last);
    }
    age.Add(std::max(begin_, last), end_, source);
    ++clients_;
    return age;
  }

  std::vector<uint64_t> CompleteWindows() const {
    std::vector<uint64_t> values;
    for (const auto& [_, span] : spans_) {
      if (span.count == clients_) values.push_back(span.last - span.first);
    }
    return values;
  }

  uint64_t Generated() const { return final_ - initial_; }
  size_t Seen() const { return spans_.size(); }

 private:
  struct Span {
    uint64_t first = 0;
    uint64_t last = 0;
    size_t count = 0;
  };
  uint64_t begin_, end_, initial_, final_;
  size_t clients_ = 0;
  std::unordered_map<uint64_t, Span> spans_;
};

}  // namespace mdd::bench
