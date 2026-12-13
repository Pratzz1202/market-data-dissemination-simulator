#include "common/recording.h"

#include <array>
#include <string_view>

#include "common/logging.h"

namespace mdd::common {

namespace {

// A single recorded event is one snapshot or one incremental; anything past
// this bound means a corrupt or foreign file, not real data.
constexpr uint32_t kMaxRecordBytes = 64u * 1024u * 1024u;

constexpr std::string_view kMagic = "MDD2";

// Reflected Castagnoli polynomial. Cover the exact framing and payload bytes.
uint32_t Extend(uint32_t crc, std::string_view bytes) {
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

std::string LittleEndian(uint64_t value, size_t size) {
  std::string bytes(size, '\0');
  for (char& byte : bytes) {
    byte = static_cast<char>(value & 255U);
    value >>= 8;
  }
  return bytes;
}

uint32_t Size(const std::string& header) {
  uint32_t value = 0;
  unsigned shift = 0;
  for (unsigned char byte : header) {
    value |= static_cast<uint32_t>(byte) << shift;
    shift += 8;
  }
  return value;
}

std::string Footer(uint64_t count, uint32_t crc) {
  return LittleEndian(0, 4) + LittleEndian(count, 8) + LittleEndian(crc, 4);
}

}  // namespace

Recorder::Recorder() = default;
Recorder::~Recorder() { Close(); }

bool Recorder::Open(const std::string& path, std::string* error) {
  std::lock_guard<std::mutex> lock(mu_);
  out_.open(path, std::ios::binary | std::ios::trunc);
  if (!out_.is_open()) {
    if (error != nullptr) {
      *error = "failed to open record file: " + path;
    }
    return false;
  }
  count_ = 0;
  crc_ = 0;
  out_ << kMagic;
  failed_ = !out_;
  enabled_ = !failed_;
  if (failed_ && error) *error = "cannot write recording header";
  return enabled_;
}

bool Recorder::Close() {
  std::lock_guard<std::mutex> lock(mu_);
  enabled_ = false;
  if (out_.is_open()) {
    if (!failed_) out_ << Footer(count_, crc_);
    out_.close();
    if (!out_) failed_ = true;
  }
  return !failed_;
}

bool Recorder::Enabled() const {
  std::lock_guard<std::mutex> lock(mu_);
  return enabled_;
}

bool Recorder::RecordSnapshot(const mdd::Snapshot& snapshot) {
  mdd::RecordedEvent event;
  event.set_record_timestamp_ns(NowNs());
  *event.mutable_snapshot() = snapshot;
  return WriteRecord(event);
}

bool Recorder::RecordIncremental(const mdd::Incremental& incremental) {
  mdd::RecordedEvent event;
  event.set_record_timestamp_ns(NowNs());
  *event.mutable_incremental() = incremental;
  return WriteRecord(event);
}

bool Recorder::WriteRecord(const mdd::RecordedEvent& event) {
  std::lock_guard<std::mutex> lock(mu_);
  if (!enabled_ || !out_.is_open()) {
    return false;
  }
  std::string payload;
  if (event.ByteSizeLong() <= kMaxRecordBytes && event.SerializeToString(&payload)) {
    const auto header = LittleEndian(payload.size(), 4);
    if (out_ << header << payload) {
      crc_ = Extend(Extend(crc_, header), payload);
      ++count_;
      return true;
    }
  }
  failed_ = true;
  enabled_ = false;
  Logger::Instance().Log("record_write_failed", {});
  return false;
}

bool RecordReader::Open(const std::string& path, std::string* error) {
  Close();
  failed_ = verified_ = false;
  count_ = crc_ = 0;
  in_.open(path, std::ios::binary);
  if (!in_) {
    if (error) *error = "failed to open record file: " + path;
    return false;
  }
  std::string prefix(kMagic.size(), '\0');
  in_.read(prefix.data(), static_cast<std::streamsize>(prefix.size()));
  legacy_ = prefix != kMagic;
  if (legacy_) {
    in_.clear();
    in_.seekg(0);
  }
  return true;
}

void RecordReader::Close() {
  if (in_.is_open()) in_.close();
}

std::optional<mdd::RecordedEvent> RecordReader::Next() {
  if (!in_.is_open() || failed_ || verified_) return std::nullopt;
  if (legacy_ && in_.peek() == std::char_traits<char>::eof() && in_.eof() && !in_.bad()) {
    if (count_ == 0) failed_ = true;
    return std::nullopt;
  }

  std::string header(4, '\0');
  if (!in_.read(header.data(), static_cast<std::streamsize>(header.size()))) {
    failed_ = true;
    return std::nullopt;
  }
  const uint32_t size = Size(header);
  if (size == 0 && !legacy_) {
    std::string tail(12, '\0');
    verified_ = in_.read(tail.data(), static_cast<std::streamsize>(tail.size())) &&
                header + tail == Footer(count_, crc_) &&
                in_.peek() == std::char_traits<char>::eof() && in_.eof() && !in_.bad();
    failed_ = !verified_;
    return std::nullopt;
  }
  if (size == 0 || size > kMaxRecordBytes) {
    failed_ = true;
    return std::nullopt;
  }
  std::string payload(size, '\0');
  mdd::RecordedEvent event;
  if (!in_.read(payload.data(), size) || !event.ParseFromString(payload) ||
      (!event.has_snapshot() && !event.has_incremental())) {
    failed_ = true;
    return std::nullopt;
  }
  crc_ = Extend(Extend(crc_, header), payload);
  ++count_;
  return event;
}

}  // namespace mdd::common
