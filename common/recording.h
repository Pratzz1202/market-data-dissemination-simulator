#pragma once

#include <cstdint>
#include <fstream>
#include <mutex>
#include <optional>
#include <string>

#include "mdd.pb.h"

namespace mdd::common {

class Recorder {
 public:
  Recorder();
  ~Recorder();

  bool Open(const std::string& path, std::string* error);
  bool Close();

  bool Enabled() const;

  bool RecordSnapshot(const mdd::Snapshot& snapshot);
  bool RecordIncremental(const mdd::Incremental& incremental);

 private:
  bool WriteRecord(const mdd::RecordedEvent& event);

  mutable std::mutex mu_;
  std::ofstream out_;
  bool enabled_ = false;
  uint64_t count_ = 0;
  uint32_t crc_ = 0;
  bool failed_ = false;
};

// Verified() covers the MDD2 footer, including a valid count of zero.
class RecordReader {
 public:
  bool Open(const std::string& path, std::string* error);
  void Close();

  std::optional<mdd::RecordedEvent> Next();
  bool Failed() const { return failed_; }
  bool Verified() const { return verified_; }

 private:
  std::ifstream in_;
  uint64_t count_ = 0;
  uint32_t crc_ = 0;
  bool legacy_ = false;
  bool verified_ = false;
  bool failed_ = false;
};

}  // namespace mdd::common
