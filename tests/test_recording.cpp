#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>

#include "common/logging.h"
#include "common/recording.h"
#include "tests/test_util.h"

namespace {

struct ScopedTempFile {
  explicit ScopedTempFile(const std::string& name)
      : path((std::filesystem::temp_directory_path() / name).string()) {}
  ~ScopedTempFile() {
    std::error_code ec;
    std::filesystem::remove(path, ec);
  }
  std::string path;
};

int TestEmptyAndHeaderOnlyRecordingsFail() {
  const auto suffix = mdd::common::ToString(mdd::common::NowNs()) + ".record";
  mdd::common::RecordReader reader;

  // 0-byte empty file is treated as a truncated legacy recording and fails.
  const ScopedTempFile empty("mdd_empty_" + suffix);
  {
    std::ofstream out(empty.path, std::ios::binary);
  }
  CHECK(reader.Open(empty.path, nullptr));
  CHECK(!reader.Next().has_value());
  CHECK(reader.Failed());
  CHECK(!reader.Verified());

  // Sub-header (< 4 bytes) truncated recording fails.
  const ScopedTempFile sub_header("mdd_subheader_" + suffix);
  {
    std::ofstream out(sub_header.path, std::ios::binary);
    out.write("MD", 2);
  }
  CHECK(reader.Open(sub_header.path, nullptr));
  CHECK(!reader.Next().has_value());
  CHECK(reader.Failed());
  CHECK(!reader.Verified());

  // 4-byte "MDD2" header-only recording missing its 16-byte footer fails.
  const ScopedTempFile header_only("mdd_header_only_" + suffix);
  {
    std::ofstream out(header_only.path, std::ios::binary);
    out.write("MDD2", 4);
  }
  CHECK(reader.Open(header_only.path, nullptr));
  CHECK(!reader.Next().has_value());
  CHECK(reader.Failed());
  CHECK(!reader.Verified());

  // Cleanly closed zero-event MDD2 container passes footer integrity verification
  // (mdd_replay separately rejects zero-event workloads).
  const ScopedTempFile valid_empty("mdd_valid_empty_" + suffix);
  mdd::common::Recorder recorder;
  CHECK(recorder.Open(valid_empty.path, nullptr));
  CHECK(recorder.Close());
  CHECK(reader.Open(valid_empty.path, nullptr));
  CHECK(!reader.Next().has_value());
  CHECK(!reader.Failed());
  CHECK(reader.Verified());
  return 0;
}

}  // namespace

int main() {
  if (TestEmptyAndHeaderOnlyRecordingsFail() != 0) return 1;
  std::cout << "test_recording passed\n";
  return 0;
}
