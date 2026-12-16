#pragma once
#include <array>
#include <cstdint>
#include <string_view>

namespace mdd::common {
// Reflected Castagnoli polynomial. Cover the exact framing and payload bytes.
inline uint32_t Extend(uint32_t crc, std::string_view bytes) {
  static constexpr auto table = [] {
    std::array<uint32_t, 256> values{};
    for (uint32_t i = 0; i < values.size(); ++i) {
      uint32_t x = i;
      for (int bit = 0; bit < 8; ++bit) x = (x >> 1) ^ ((x & 1) ? 0x82f63b78U : 0U);
      values[i] = x;
    }
    return values;
  }();
  crc = ~crc;
  for (unsigned char byte : bytes) crc = table[(crc ^ byte) & 255U] ^ (crc >> 8);
  return ~crc;
}

// Bids descending, (0,0) separator, asks ascending. A valid level has
// positive quantity, so the separator cannot be mistaken for a price level.
template <class Bids, class Asks>
uint32_t BookChecksum(const Bids& bids, const Asks& asks, uint32_t depth) {
  uint32_t crc = 0;
  auto add = [&](uint64_t price, uint64_t size) {
    std::array<char, 16> buf{};
    for (unsigned i = 0; i < 8; ++i) {
      buf[i] = static_cast<char>((price >> (8 * i)) & 255);
      buf[8 + i] = static_cast<char>((size >> (8 * i)) & 255);
    }
    crc = Extend(crc, {buf.data(), buf.size()});
  };
  auto side = [&](const auto& levels) {
    uint32_t left = depth;
    for (const auto& [price, size] : levels) {
      if (!left) break;
      add(price, size);
      --left;
    }
  };
  side(bids);
  add(0, 0);
  side(asks);
  return crc;
}
}  // namespace mdd::common
