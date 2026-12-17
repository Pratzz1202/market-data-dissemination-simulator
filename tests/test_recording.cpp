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

  const ScopedTempFile incomplete("mdd_incomplete_" + suffix);
  for (const auto* bytes : {"", "MD", "MDD2"}) {
    {
      std::ofstream out(incomplete.path, std::ios::binary);
      out << bytes;
    }
    CHECK(reader.Open(incomplete.path, nullptr));
    CHECK(!reader.Next().has_value());
    CHECK(reader.Failed());
    CHECK(!reader.Verified());
    reader.Close();
  }

  // A zero-event recording with a footer is a complete container.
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
